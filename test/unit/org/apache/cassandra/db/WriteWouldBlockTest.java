/*
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements.  See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership.  The ASF licenses this file
 * to you under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance
 * with the License.  You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package org.apache.cassandra.db;

import java.lang.reflect.Field;
import java.nio.ByteBuffer;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.locks.ReentrantLock;

import org.junit.After;
import org.junit.Before;
import org.junit.BeforeClass;
import org.junit.Test;

import org.apache.cassandra.concurrent.ExecutorLocals;
import org.apache.cassandra.concurrent.InfiniteLoopExecutor;
import org.apache.cassandra.concurrent.Stage;
import org.apache.cassandra.cql3.CQLTester;
import org.apache.cassandra.db.WriteWouldBlockException.HandOff;
import org.apache.cassandra.db.WriteWouldBlockException.Reason;
import org.apache.cassandra.db.commitlog.AbstractCommitLogSegmentManager;
import org.apache.cassandra.db.commitlog.CommitLog;
import org.apache.cassandra.db.commitlog.CommitLogPosition;
import org.apache.cassandra.db.memtable.AbstractAllocatorMemtable;
import org.apache.cassandra.db.memtable.TrieMemtable;
import org.apache.cassandra.db.partitions.PartitionUpdate;
import org.apache.cassandra.exceptions.WriteTimeoutException;
import org.apache.cassandra.net.Message;
import org.apache.cassandra.net.MessageFlag;
import org.apache.cassandra.net.MessagingService;
import org.apache.cassandra.net.Verb;
import org.apache.cassandra.utils.concurrent.Future;
import org.apache.cassandra.utils.concurrent.OpOrder;
import org.apache.cassandra.utils.memory.MemtableAllocator;
import org.apache.cassandra.utils.memory.MemtablePool;

import static org.apache.cassandra.config.CassandraRelevantProperties.CQL_REPLICA_WRITES_ON_LOOP;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertNotNull;
import static org.junit.Assert.assertNull;
import static org.junit.Assert.assertSame;
import static org.junit.Assert.assertTrue;
import static org.junit.Assert.fail;

/**
 * A replica write applied inside the write scope, as on an event loop: each wait before the commit log append gives up
 * with nothing changed, and the stage redoes the apply once; a contended memtable shard after the append hands the rest
 * of the apply to the stage, which logs nothing again and acknowledges once.
 */
public class WriteWouldBlockTest extends CQLTester
{
    @BeforeClass
    public static void setUpClass()
    {
        // Read once at class-init, which server preparation triggers
        CQL_REPLICA_WRITES_ON_LOOP.setString("true");
        CQLTester.setUpClass();
        assertTrue(WriteWouldBlockException.ENABLED);
    }

    private final AtomicInteger acks = new AtomicInteger();
    private final AtomicInteger failures = new AtomicInteger();
    private ColumnFamilyStore cfs;

    @Before
    public void setUp()
    {
        createTable("CREATE TABLE %s (k int PRIMARY KEY, v blob) WITH memtable = 'trie'");
        cfs = getCurrentColumnFamilyStore();
        acks.set(0);
        failures.set(0);
        MessagingService.instance().outboundSink.add((message, to, type) -> {
            if (message.verb() == Verb.MUTATION_RSP)
                acks.incrementAndGet();
            if (message.verb() == Verb.FAILURE_RSP)
                failures.incrementAndGet();
            return false;
        });
    }

    @After
    public void tearDown()
    {
        MessagingService.instance().outboundSink.clear();
        WriteWouldBlockException.exitScope();
    }

    @Test
    public void syncLagGivesUpBeforeAnyChange() throws Throwable
    {
        Object service = field(CommitLog.class, "executor").get(CommitLog.instance);
        Field lastSyncedAt = field(service.getClass().getSuperclass(), "lastSyncedAt");
        long synced = lastSyncedAt.getLong(service);
        HandOff rest;
        lastSyncedAt.setLong(service, synced - TimeUnit.HOURS.toNanos(1));
        try
        {
            rest = giveUp(Reason.SYNC_LAG, mutation(1, 16));
        }
        finally
        {
            lastSyncedAt.setLong(service, synced);
        }
        assertAppliedOnceOnStage(rest, 1);
    }

    @Test
    public void fullSegmentWithNoneReadyGivesUpBeforeAnyChange() throws Throwable
    {
        AbstractCommitLogSegmentManager segments = CommitLog.instance.segmentManager;
        segments.awaitManagementTasksCompletion();
        Object allocator = field(InfiniteLoopExecutor.class, "task").get(field(AbstractCommitLogSegmentManager.class, "executor").get(segments));
        Mutation big = mutation(2, 1 << 20);
        HandOff rest = null;
        // Holding its monitor stops the allocator preparing the next segment
        synchronized (allocator)
        {
            // Outside the scope, fill the segment until the writer takes the one already prepared
            long segment = CommitLog.instance.getCurrentPosition().segmentId;
            while (CommitLog.instance.getCurrentPosition().segmentId == segment)
                big.apply();

            // Inside it, fill the new segment until a write finds it full with none ready
            for (int i = 0; i < 10 && rest == null; i++)
            {
                CommitLogPosition position = CommitLog.instance.getCurrentPosition();
                long applied = applied();
                HandOff handedOff = applyInScope(big);
                if (handedOff != null)
                {
                    assertEquals("nothing logged", position, CommitLog.instance.getCurrentPosition());
                    assertEquals("memtable untouched", applied, applied());
                    rest = handedOff;
                }
            }
        }
        assertNotNull("a write gave up when the segment filled", rest);
        acks.set(0);
        assertAppliedOnceOnStage(rest, 2);
    }

    @Test
    public void fullMemtablePoolGivesUpBeforeAnyChange() throws Throwable
    {
        Mutation large = mutation(3, 64 << 10);
        HandOff rest;
        try (Hog hog = new Hog(large.serializedSize(MessagingService.current_version) / 2))
        {
            rest = giveUp(Reason.MEMORY, large);
        }
        assertAppliedOnceOnStage(rest, 3);
    }

    @Test
    public void fullMemtablePoolAfterTheAppendHandsOverBeforeTheMemtable()
    {
        PartitionUpdate update = mutation(4, 16).getPartitionUpdates().iterator().next();
        long applied = applied();
        try (Hog hog = new Hog(-1); OpOrder.Group group = Keyspace.writeOrder.start())
        {
            WriteWouldBlockException.enterScope();
            try
            {
                cfs.apply(update, new CassandraWriteContext(group, null), true);
                fail("a full pool must hand the rest of the apply over");
            }
            catch (WriteWouldBlockException e)
            {
                assertSame(Reason.MEMORY, e.reason);
            }
            finally
            {
                WriteWouldBlockException.exitScope();
            }
        }
        assertEquals("memtable untouched", applied, applied());
    }

    /** A stage writer holds the shard lock while parked; the loop must not wait behind it. */
    @Test
    public void contendedShardHandsTheRestOfTheApplyToTheStage() throws Throwable
    {
        List<ReentrantLock> locks = shardLocks((TrieMemtable) cfs.getCurrentMemtable());
        CountDownLatch held = new CountDownLatch(1), release = new CountDownLatch(1);
        Thread holder = new Thread(() -> {
            locks.forEach(ReentrantLock::lock);
            held.countDown();
            try
            {
                release.await();
            }
            catch (InterruptedException e)
            {
                Thread.currentThread().interrupt();
            }
            finally
            {
                locks.forEach(ReentrantLock::unlock);
            }
        }, "parked-lock-holder");
        holder.start();
        held.await();

        long logged = logged(), applied = applied(), continuations = WriteWouldBlockException.continuationCount(Reason.SHARD_LOCK);
        HandOff rest;
        try
        {
            rest = applyInScope(mutation(5, 16));
            assertTrue("the loop returned while the lock is still held", holder.isAlive());
        }
        catch (Throwable t)
        {
            release.countDown();
            throw t;
        }
        assertNotNull(rest);
        assertTrue(rest.holdsWriteGroup());
        assertEquals("logged once, before the hand-off", logged + 1, logged());
        assertEquals("memtable untouched", applied, applied());
        assertEquals("no ack before the rest is applied", 0, acks.get());
        assertEquals(continuations + 1, WriteWouldBlockException.continuationCount(Reason.SHARD_LOCK));

        AtomicBoolean inScopeOnStage = new AtomicBoolean(true);
        Future<?> stage = Stage.MUTATION.submit(() -> {
            inScopeOnStage.set(WriteWouldBlockException.inScope());
            rest.run();
        });
        Thread.sleep(200);
        assertFalse("the stage waits for the lock, as it does today", stage.isDone());
        release.countDown();
        stage.get(10, TimeUnit.SECONDS);
        holder.join();

        assertFalse("the scope never reaches the stage", inScopeOnStage.get());
        assertEquals("never logged twice", logged + 1, logged());
        assertEquals(applied + 1, applied());
        assertEquals("acknowledged once", 1, acks.get());
        assertRows(execute("SELECT k FROM %s WHERE k = 5"), row(5));
    }

    @Test
    public void aContinuationThatThrowsAnswersTheCoordinator()
    {
        Message<Mutation> message = Message.outWithFlag(Verb.MUTATION_REQ, mutation(6, 16), MessageFlag.CALL_BACK_ON_FAILURE);
        MutationVerbHandler.instance.failed(message, new IllegalStateException("memtable space exhausted"));
        assertEquals("the coordinator is told at once, not left to time out", 1, failures.get());

        MutationVerbHandler.instance.failed(message, new WriteTimeoutException(WriteType.SIMPLE, ConsistencyLevel.ONE, 0, 1));
        assertEquals("a write timeout is not answered, as on the stage", 1, failures.get());
    }

    /**
     * A continuation holds its write's op group, which a flush waits for. With every mutation stage worker blocked it
     * must still run, so the flush completes.
     */
    @Test
    public void aContinuationDoesNotQueueBehindBlockedStageWorkers() throws Throwable
    {
        // A clean memtable flushes without waiting for anything
        execute("INSERT INTO %s (k, v) VALUES (100, 0x00)");
        List<ReentrantLock> locks = shardLocks((TrieMemtable) cfs.getCurrentMemtable());
        HandOff rest;
        Thread holder = lockAll(locks);
        CountDownLatch releaseHolder = holderRelease;
        try
        {
            rest = applyInScope(mutation(6, 16));
        }
        finally
        {
            releaseHolder.countDown();
            holder.join();
        }
        assertNotNull(rest);
        assertTrue(rest.holdsWriteGroup());

        int workers = Stage.MUTATION.executor().getMaximumPoolSize();
        CountDownLatch started = new CountDownLatch(workers), unblock = new CountDownLatch(1), done = new CountDownLatch(1);
        for (int i = 0; i < workers; i++)
        {
            Stage.MUTATION.execute(() -> {
                started.countDown();
                try
                {
                    unblock.await();
                }
                catch (InterruptedException e)
                {
                    Thread.currentThread().interrupt();
                }
            });
        }
        try
        {
            assertTrue("every mutation stage worker is blocked", started.await(10, TimeUnit.SECONDS));
            long applied = applied();
            CountDownLatch flushed = new CountDownLatch(1);
            new Thread(() -> {
                cfs.forceBlockingFlush(ColumnFamilyStore.FlushReason.UNIT_TESTS);
                flushed.countDown();
            }, "flusher").start();
            assertFalse("the flush waits for the continuation's op group", flushed.await(200, TimeUnit.MILLISECONDS));

            rest.execute(ExecutorLocals.none(), Stage.MUTATION, done::countDown);
            assertTrue("the continuation ran with the stage blocked", done.await(10, TimeUnit.SECONDS));
            assertTrue("the flush completed", flushed.await(10, TimeUnit.SECONDS));
            assertEquals(applied + 1, applied());
            assertEquals("acknowledged once", 1, acks.get());
            assertTrue(WriteWouldBlockException.peakConcurrentContinuations() >= 1);
        }
        finally
        {
            unblock.countDown();
            // Its open op group would stall every later flush
            if (done.getCount() > 0)
                rest.run();
        }
        assertRows(execute("SELECT k FROM %s WHERE k = 6"), row(6));
    }

    private CountDownLatch holderRelease;

    /** Starts a thread that takes every lock and holds them, parked, until {@link #holderRelease} opens. */
    private Thread lockAll(List<ReentrantLock> locks) throws InterruptedException
    {
        CountDownLatch held = new CountDownLatch(1), release = new CountDownLatch(1);
        holderRelease = release;
        Thread holder = new Thread(() -> {
            locks.forEach(ReentrantLock::lock);
            held.countDown();
            try
            {
                release.await();
            }
            catch (InterruptedException e)
            {
                Thread.currentThread().interrupt();
            }
            finally
            {
                locks.forEach(ReentrantLock::unlock);
            }
        }, "parked-lock-holder");
        holder.start();
        held.await();
        return holder;
    }

    @Test
    public void exitingTheScopeReturnsAnUntakenHandOff()
    {
        WriteWouldBlockException.enterScope();
        assertTrue(WriteWouldBlockException.mayGiveUp());
        WriteWouldBlockException.lockAcquired();
        assertTrue(WriteWouldBlockException.inScope());
        assertFalse("no give-up while holding a shard lock", WriteWouldBlockException.mayGiveUp());
        WriteWouldBlockException.lockReleased();
        WriteWouldBlockException.handOffContinuation(() -> {});
        HandOff left = WriteWouldBlockException.exitScope();
        assertNotNull(left);
        assertTrue(left.holdsWriteGroup());
        assertFalse(WriteWouldBlockException.inScope());
        assertNull(WriteWouldBlockException.exitScope());
    }

    /** Delivers {@code mutation} inside the scope and asserts it gave up with nothing written or acknowledged. */
    private HandOff giveUp(Reason reason, Mutation mutation)
    {
        CommitLogPosition position = CommitLog.instance.getCurrentPosition();
        long logged = logged(), applied = applied(), gaveUp = WriteWouldBlockException.gaveUpCount(reason);
        HandOff rest = applyInScope(mutation);
        assertNotNull("gave up", rest);
        assertFalse("a redo holds no op group", rest.holdsWriteGroup());
        assertEquals(gaveUp + 1, WriteWouldBlockException.gaveUpCount(reason));
        assertEquals("nothing logged", position, CommitLog.instance.getCurrentPosition());
        assertEquals(logged, logged());
        assertEquals("memtable untouched", applied, applied());
        assertEquals(0, acks.get());
        return rest;
    }

    private void assertAppliedOnceOnStage(HandOff rest, int key) throws Exception
    {
        long logged = logged(), applied = applied();
        AtomicBoolean inScopeOnStage = new AtomicBoolean(true);
        Stage.MUTATION.submit(() -> {
            inScopeOnStage.set(WriteWouldBlockException.inScope());
            rest.run();
        }).get(10, TimeUnit.SECONDS);
        assertFalse("the scope never reaches the stage", inScopeOnStage.get());
        assertEquals(logged + 1, logged());
        assertEquals(applied + 1, applied());
        assertEquals("acknowledged once", 1, acks.get());
        assertRows(execute("SELECT k FROM %s WHERE k = ?", key), row(key));
    }

    /** As the router's loop task does: deliver in scope, then take what was handed off. */
    private static HandOff applyInScope(Mutation mutation)
    {
        WriteWouldBlockException.enterScope();
        try
        {
            MutationVerbHandler.instance.doVerb(Message.out(Verb.MUTATION_REQ, mutation));
            return WriteWouldBlockException.takeHandOff();
        }
        finally
        {
            assertNull(WriteWouldBlockException.exitScope());
        }
    }

    private Mutation mutation(int k, int valueBytes)
    {
        PartitionUpdate.SimpleBuilder builder = PartitionUpdate.simpleBuilder(cfs.metadata(), k);
        builder.row().add("v", ByteBuffer.allocate(valueBytes));
        return builder.buildAsMutation();
    }

    private long applied()
    {
        return cfs.metric.writeLatency.latency.getCount();
    }

    private static long logged()
    {
        return CommitLog.instance.metrics.completedTasks.getValue();
    }

    private static List<ReentrantLock> shardLocks(TrieMemtable memtable) throws ReflectiveOperationException
    {
        List<ReentrantLock> locks = new ArrayList<>();
        for (Object shard : (Object[]) field(TrieMemtable.class, "shards").get(memtable))
            locks.add((ReentrantLock) field(shard.getClass(), "writeLock").get(shard));
        return locks;
    }

    private static Field field(Class<?> type, String name) throws NoSuchFieldException
    {
        Field field = type.getDeclaredField(name);
        field.setAccessible(true);
        return field;
    }

    /** Takes memtable memory until only {@code room} bytes remain under the limit. */
    private static final class Hog implements AutoCloseable
    {
        final MemtableAllocator.SubAllocator allocator;
        final OpOrder.Group group = Keyspace.writeOrder.start();
        final long size;

        Hog(long room)
        {
            MemtablePool.SubPool pool = AbstractAllocatorMemtable.MEMORY_POOL.onHeap;
            allocator = pool.newAllocator();
            size = pool.limit - pool.used() - room;
            // In scope the allocation overshoots instead of parking, should another writer race it
            WriteWouldBlockException.enterScope();
            try
            {
                allocator.allocate(size, group);
            }
            finally
            {
                WriteWouldBlockException.exitScope();
            }
        }

        @Override
        public void close()
        {
            allocator.adjust(-size, group);
            group.close();
        }
    }
}
