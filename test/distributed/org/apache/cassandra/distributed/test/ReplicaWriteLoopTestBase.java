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

package org.apache.cassandra.distributed.test;

import java.net.InetSocketAddress;
import java.nio.ByteBuffer;
import java.util.Collections;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.Callable;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Predicate;

import com.datastax.driver.core.ConsistencyLevel;
import com.datastax.driver.core.PreparedStatement;
import com.datastax.driver.core.Row;
import com.datastax.driver.core.Session;
import com.datastax.driver.core.policies.RoundRobinPolicy;
import com.datastax.driver.core.policies.WhiteListPolicy;

import net.bytebuddy.ByteBuddy;
import net.bytebuddy.dynamic.loading.ClassLoadingStrategy;
import net.bytebuddy.implementation.MethodDelegation;
import net.bytebuddy.implementation.bind.annotation.SuperCall;

import org.junit.AfterClass;

import org.apache.cassandra.db.Keyspace;
import org.apache.cassandra.db.Mutation;
import org.apache.cassandra.db.WriteWouldBlockException;
import org.apache.cassandra.db.commitlog.CommitLog;
import org.apache.cassandra.db.partitions.PartitionUpdate;
import org.apache.cassandra.distributed.Cluster;
import org.apache.cassandra.locator.InetAddressAndPort;
import org.apache.cassandra.net.Message;
import org.apache.cassandra.net.MessageFlag;
import org.apache.cassandra.net.MessagingService;
import org.apache.cassandra.net.OutboundConnections;
import org.apache.cassandra.net.ReplicaWriteLoopRouter;
import org.apache.cassandra.net.Verb;
import org.apache.cassandra.schema.Schema;
import org.apache.cassandra.schema.TableMetadata;
import org.apache.cassandra.transport.NativeLoops;
import org.apache.cassandra.utils.FBUtilities;

import io.netty.util.concurrent.EventExecutor;

import static net.bytebuddy.matcher.ElementMatchers.named;
import static org.apache.cassandra.config.CassandraRelevantProperties.CQL_INTERNODE_LOOP_CONNECTIONS;
import static org.apache.cassandra.config.CassandraRelevantProperties.CQL_INTERNODE_LOOP_REPLIES;
import static org.apache.cassandra.config.CassandraRelevantProperties.CQL_NATIVE_LOOPS;
import static org.apache.cassandra.config.CassandraRelevantProperties.CQL_REPLICA_WRITES_ON_LOOP;
import static org.apache.cassandra.distributed.api.Feature.GOSSIP;
import static org.apache.cassandra.distributed.api.Feature.NATIVE_PROTOCOL;
import static org.apache.cassandra.distributed.api.Feature.NETWORK;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertNull;
import static org.junit.Assert.assertTrue;
import static org.junit.Assume.assumeTrue;

/**
 * Replica writes on the native-transport loops of nodes 2 and 3, over real Netty loop connections. Node 1 sends each
 * MUTATION_REQ from one of its loops, as a coordinator running there would; in-JVM delivery would skip
 * {@code InboundMessageHandler}, where the replica routes them.
 */
public abstract class ReplicaWriteLoopTestBase extends TestBaseImpl
{
    static final AtomicInteger nextKey = new AtomicInteger();

    static Cluster cluster;
    static com.datastax.driver.core.Cluster driver;
    static Session session;

    static void startCluster(String... tables) throws Throwable
    {
        assumeTrue("writes on event loops need a direct I/O commit log (Linux)", FBUtilities.isLinux);
        // Read once at class-init inside each instance, so they must be set before the instances start
        CQL_REPLICA_WRITES_ON_LOOP.setString("true");
        CQL_INTERNODE_LOOP_CONNECTIONS.setString("true");
        CQL_INTERNODE_LOOP_REPLIES.setString("true");
        CQL_NATIVE_LOOPS.setString("4");

        cluster = init(Cluster.build(3)
                              .withInstanceInitializer(ForcedSyncLag::install)
                              .withConfig(c -> c.with(NATIVE_PROTOCOL, GOSSIP, NETWORK)
                                                .set("dynamic_snitch", false)
                                                .set("commitlog_disk_access_mode", "direct")
                                                .set("materialized_views_enabled", true)
                                                .set("memtable", Map.of("configurations",
                                                                        Map.of("default", Map.of("class_name", "TrieMemtable")))))
                              .start());
        driver = com.datastax.driver.core.Cluster.builder()
                                                 .addContactPoint(cluster.get(1).broadcastAddress().getHostString())
                                                 .withLoadBalancingPolicy(new WhiteListPolicy(new RoundRobinPolicy(),
                                                                                              Collections.singletonList(new InetSocketAddress(cluster.get(1).broadcastAddress().getAddress(), 9042))))
                                                 .build();
        session = driver.connect();
        session.execute("CREATE KEYSPACE ks WITH replication = {'class':'SimpleStrategy','replication_factor':3}");
        for (String table : tables)
            session.execute("CREATE TABLE ks." + table + " (k int PRIMARY KEY, n int, v blob) WITH speculative_retry = 'NONE'");
        awaitLoopConnections();
    }

    @AfterClass
    public static void tearDownClass() throws Exception
    {
        try
        {
            if (session != null)
                session.close();
            if (driver != null)
                driver.close();
            if (cluster != null)
                cluster.close();
        }
        finally
        {
            CQL_REPLICA_WRITES_ON_LOOP.reset();
            CQL_INTERNODE_LOOP_CONNECTIONS.reset();
            CQL_INTERNODE_LOOP_REPLIES.reset();
            CQL_NATIVE_LOOPS.reset();
        }
    }

    /** The last key written is found through the new index or view, which builds and updates asynchronously. */
    static void assertFound(String query, int n) throws InterruptedException
    {
        for (int attempt = 0; attempt < 50 && session.execute(query, n).all().isEmpty(); attempt++)
            Thread.sleep(100);
        assertEquals(1, session.execute(query, n).all().size());
    }

    /** Writes keep arriving on the loops while {@code ddl} runs; none fails, and later writes go where they now must. */
    static void schemaChangeMidLoad(String table, String ddl, boolean staysOnLoop) throws Throwable
    {
        int batch = 25;
        AtomicBoolean stop = new AtomicBoolean();
        AtomicReference<Throwable> failure = new AtomicReference<>();
        AtomicInteger written = new AtomicInteger();
        long[] start = replicaCounts(table);
        Thread loader = new Thread(() -> {
            try
            {
                while (!stop.get())
                {
                    writeFromLoops(table, nextKey.getAndAdd(batch), batch, 16);
                    written.addAndGet(batch);
                }
            }
            catch (Throwable t)
            {
                failure.set(t);
            }
        });
        loader.start();
        try
        {
            while (written.get() < 2 * batch && failure.get() == null)
                Thread.sleep(10);
            session.execute(ddl);
            int afterDdl = written.get();
            while (written.get() < afterDdl + 2 * batch && failure.get() == null)
                Thread.sleep(10);
        }
        finally
        {
            stop.set(true);
            loader.join();
        }
        assertNull("writes failed while the schema changed; continuations " + (replicaCounts(table)[6] - start[6]), failure.get());
        assertEquals("every write applied once per replica", 2 * written.get(), replicaCounts(table)[2] - start[2]);

        int from = nextKey.getAndAdd(batch);
        long[] before = replicaCounts(table);
        writeFromLoops(table, from, batch, 16);
        long[] after = replicaCounts(table);
        if (staysOnLoop)
        {
            assertEquals(2 * batch, after[0] - before[0]);
        }
        else
        {
            assertEquals("no write runs on a loop once the table no longer qualifies", 0, after[0] - before[0]);
            assertEquals(2 * batch, after[1] - before[1]);
        }
        assertEquals(2 * batch, after[2] - before[2]);
        assertQuorumReads(table, from, batch);
    }

    /** Write until a full pass runs on the replicas' loops: every loop of node 1 has connected to both peers. */
    private static void awaitLoopConnections() throws InterruptedException
    {
        for (int pass = 0; pass < 20; pass++)
        {
            long routed = replicaCounts("tbl")[0];
            writeFromLoops("tbl", nextKey.getAndAdd(50), 50, 16);
            if (replicaCounts("tbl")[0] - routed == 100)
                return;
            // A failed connect waits a second before the next try
            Thread.sleep(1100);
        }
        throw new AssertionError("loop connections never all established");
    }

    static void writeFromLoops(String table, int from, int count, int valueBytes)
    {
        InetSocketAddress[] peers = peers();
        cluster.get(1).runOnInstance(() -> send(table, from, count, valueBytes, peers, true));
    }

    static InetSocketAddress[] peers()
    {
        return new InetSocketAddress[]{ cluster.get(2).broadcastAddress(), cluster.get(3).broadcastAddress() };
    }

    /** Applies each write on node 1 and sends it to the peers, from node 1's loops or from this thread. */
    static void send(String table, int from, int count, int valueBytes, InetSocketAddress[] peers, boolean fromLoops)
    {
        TableMetadata metadata = Schema.instance.getTableMetadata("ks", table);
        EventExecutor[] loops = NativeLoops.loops();
        CountDownLatch acks = new CountDownLatch(count * peers.length);
        AtomicReference<String> failure = new AtomicReference<>();
        Set<Long> pending = ConcurrentHashMap.newKeySet();
        // A MUTATION_REQ callback must be a write handler; counting the replies is enough here
        Predicate<Message<?>> replies = message -> {
            if (pending.remove(message.id()))
            {
                if (message.verb() != Verb.MUTATION_RSP)
                    failure.compareAndSet(null, message.from() + ": " + message.verb() + " " + message.payload);
                acks.countDown();
            }
            return true;
        };
        MessagingService.instance().inboundSink.add(replies);
        for (int k = from; k < from + count; k++)
        {
            PartitionUpdate.SimpleBuilder builder = PartitionUpdate.simpleBuilder(metadata, k);
            builder.row().add("n", k).add("v", value(k, valueBytes));
            Mutation mutation = builder.buildAsMutation();
            mutation.apply();
            Runnable sends = () -> {
                for (InetSocketAddress peer : peers)
                {
                    try
                    {
                        Message<Mutation> message = Message.outWithFlag(Verb.MUTATION_REQ, mutation, MessageFlag.CALL_BACK_ON_FAILURE);
                        pending.add(message.id());
                        MessagingService.instance().send(message, InetAddressAndPort.getByAddress(peer));
                    }
                    catch (Throwable t)
                    {
                        failure.compareAndSet(null, "send to " + peer + " failed: " + t);
                        acks.countDown();
                    }
                }
            };
            if (fromLoops)
                loops[k % loops.length].execute(sends);
            else
                sends.run();
        }
        try
        {
            assertTrue("writes acknowledged, missing " + acks.getCount() + ", first failure " + failure.get(), acks.await(30, TimeUnit.SECONDS));
        }
        catch (InterruptedException e)
        {
            throw new AssertionError(e);
        }
        finally
        {
            MessagingService.instance().inboundSink.remove(replies);
        }
        assertNull("a write failed", failure.get());
    }

    static ByteBuffer value(int k, int bytes)
    {
        ByteBuffer value = ByteBuffer.allocate(Math.max(4, bytes));
        value.putInt(0, k * 100);
        return value;
    }

    static void assertQuorumReads(String table, int from, int count)
    {
        PreparedStatement select = session.prepare("SELECT v FROM ks." + table + " WHERE k = ?");
        for (int k = from; k < from + count; k++)
        {
            Row row = session.execute(select.bind(k).setConsistencyLevel(ConsistencyLevel.QUORUM)).one();
            assertTrue("missing key " + k, row != null);
            ByteBuffer v = row.getBytes("v");
            assertEquals(k * 100, v.getInt(v.position()));
        }
    }

    /**
     * Summed over nodes 2 and 3: writes routed to a loop and loop fallbacks; applies to {@code table}; give-ups;
     * commit log entries written; replies sent back on the connection their request arrived on; continuations.
     */
    static long[] replicaCounts(String table)
    {
        long[] sum = new long[7];
        for (int node = 2; node <= 3; node++)
        {
            long[] v = cluster.get(node).callOnInstance(() -> {
                long gaveUp = 0, continuations = 0;
                for (WriteWouldBlockException.Reason reason : WriteWouldBlockException.Reason.values())
                {
                    gaveUp += WriteWouldBlockException.gaveUpCount(reason);
                    continuations += WriteWouldBlockException.continuationCount(reason);
                }
                return new long[]{
                    ReplicaWriteLoopRouter.routedCount(),
                    ReplicaWriteLoopRouter.fallbackCount(),
                    Keyspace.open("ks").getColumnFamilyStore(table).metric.writeLatency.latency.getCount(),
                    gaveUp,
                    CommitLog.instance.metrics.completedTasks.getValue(),
                    OutboundConnections.loopReplyCount(),
                    continuations
                };
            });
            for (int i = 0; i < sum.length; i++)
                sum[i] += v[i];
        }
        return sum;
    }

    /** Makes the replica's next {@code remaining} loop writes find the commit log behind on syncing. */
    public static class ForcedSyncLag
    {
        static final AtomicInteger remaining = new AtomicInteger();

        static void install(ClassLoader cl, int node)
        {
            new ByteBuddy().rebase(CommitLog.class)
                           .method(named("wouldWaitForSync"))
                           .intercept(MethodDelegation.to(ForcedSyncLag.class))
                           .make()
                           .load(cl, ClassLoadingStrategy.Default.INJECTION);
        }

        public static boolean wouldWaitForSync(@SuperCall Callable<Boolean> zuper) throws Exception
        {
            if (remaining.getAndUpdate(n -> Math.max(0, n - 1)) > 0)
                return true;
            return zuper.call();
        }
    }
}
