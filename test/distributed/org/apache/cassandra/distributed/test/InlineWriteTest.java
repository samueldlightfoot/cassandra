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

import java.util.ArrayList;
import java.util.List;

import com.datastax.driver.core.BatchStatement;
import com.datastax.driver.core.ConsistencyLevel;
import com.datastax.driver.core.PreparedStatement;
import com.datastax.driver.core.ResultSetFuture;
import com.datastax.driver.core.exceptions.WriteTimeoutException;

import org.junit.After;
import org.junit.BeforeClass;
import org.junit.Test;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import org.apache.cassandra.net.Verb;

import jdk.jfr.consumer.RecordedEvent;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertNotNull;
import static org.junit.Assert.assertTrue;
import static org.junit.Assert.fail;

/** Where QUORUM client writes are coordinated and applied with every loop flag on, and that each applies once. */
public class InlineWriteTest extends InlineWriteTestBase
{
    private static final Logger logger = LoggerFactory.getLogger(InlineWriteTest.class);
    private static final int WRITES = 200;

    @BeforeClass
    public static void setUpClass() throws Throwable
    {
        startCluster();
        awaitLoopConnections();
    }

    @After
    public void resetFilters()
    {
        cluster.filters().reset();
    }

    @Test
    public void quorumWritesRunOnTheLoopsEndToEnd() throws Throwable
    {
        int from = nextKey.getAndAdd(WRITES);
        Coordinator before = Coordinator.read();
        long routed = replicasRouted();
        long[] applied = { applied(1), applied(2), applied(3) };
        List<RecordedEvent> blocked = EventLoopBlockingDetector.onClientLoops(() -> write(from, WRITES, 8));
        Coordinator after = Coordinator.read();

        assertEquals("every write is coordinated on its loop", WRITES, after.inlineWrites - before.inlineWrites);
        assertEquals(0, after.fallbacks - before.fallbacks);
        for (int node = 1; node <= 3; node++)
            assertEquals("applied once on node " + node, WRITES, applied(node) - applied[node - 1]);
        assertEquals("every write reaches both replicas over loop connections and applies on arrival",
                     2 * WRITES, replicasRouted() - routed);
        assertTrue("writes leave on node 1's loop connections", after.loopSends - before.loopSends >= 2 * WRITES);
        long localOffLoop = (after.localGiveUps - before.localGiveUps) + (after.continuations - before.continuations);
        // Only a local apply finished off the loop can complete a write there
        assertTrue("writes complete on their loop: " + (after.completedOnLoop - before.completedOnLoop) + ", local applies off the loop " + localOffLoop,
                   after.completedOnLoop - before.completedOnLoop >= WRITES - localOffLoop);
        assertEquals("an event loop blocked: " + blocked, 0, blocked.size());
        logger.info("Local give-ups {}, continuations {}", after.localGiveUps - before.localGiveUps, after.continuations - before.continuations);
        assertQuorumReads(from, WRITES);
    }

    @Test
    public void readsAndWritesShareTheLoops() throws Throwable
    {
        int keys = 100;
        int from = nextKey.getAndAdd(keys);
        write(from, keys, 8);
        int next = nextKey.getAndAdd(keys);
        Coordinator before = Coordinator.read();
        List<RecordedEvent> blocked = EventLoopBlockingDetector.onClientLoops(() -> {
            List<ResultSetFuture> reads = new ArrayList<>();
            List<ResultSetFuture> writes = new ArrayList<>();
            for (int i = 0; i < keys; i++)
            {
                writes.add(session.executeAsync(insert.bind(next + i, (next + i) * 100).setConsistencyLevel(ConsistencyLevel.QUORUM)));
                reads.add(session.executeAsync(select.bind(from + i).setConsistencyLevel(ConsistencyLevel.QUORUM)));
            }
            for (ResultSetFuture write : writes)
                write.getUninterruptibly();
            for (int i = 0; i < keys; i++)
            {
                com.datastax.driver.core.Row row = reads.get(i).getUninterruptibly().one();
                assertNotNull(row);
                assertEquals((from + i) * 100, row.getInt(0));
            }
        });
        Coordinator after = Coordinator.read();

        assertEquals(keys, after.inlineWrites - before.inlineWrites);
        assertEquals(keys, after.quorumInlineReads - before.quorumInlineReads);
        assertEquals(0, after.fallbacks - before.fallbacks);
        assertEquals("an event loop blocked: " + blocked, 0, blocked.size());
        assertQuorumReads(next, keys);
    }

    @Test
    public void aLocalApplyThatWouldWaitIsRedoneOnTheStageOnce()
    {
        int count = 50;
        int from = nextKey.getAndAdd(count);
        Coordinator before = Coordinator.read();
        long routed = replicasRouted();
        long[] applied = { applied(1), applied(2), applied(3) };
        cluster.get(1).runOnInstance(() -> ReplicaWriteLoopTestBase.ForcedSyncLag.remaining.set(count));
        try
        {
            write(from, count, 4);
        }
        finally
        {
            cluster.get(1).runOnInstance(() -> ReplicaWriteLoopTestBase.ForcedSyncLag.remaining.set(0));
        }
        Coordinator after = Coordinator.read();

        assertEquals(count, after.inlineWrites - before.inlineWrites);
        assertEquals("every local apply gave up", count, after.localGiveUps - before.localGiveUps);
        for (int node = 1; node <= 3; node++)
            assertEquals("applied once on node " + node, count, applied(node) - applied[node - 1]);
        assertEquals("sent once to each replica", 2 * count, replicasRouted() - routed);
        assertQuorumReads(from, count);
    }

    @Test
    public void writeTimesOutFromTheLoopWithBothRemoteReplicasSilent()
    {
        int key = nextKey.getAndIncrement();
        cluster.filters().verbs(Verb.MUTATION_REQ.id).from(1).to(2, 3).drop();
        Coordinator before = Coordinator.read();
        try
        {
            session.execute(insert.bind(key, 0).setConsistencyLevel(ConsistencyLevel.QUORUM));
            fail("QUORUM must time out with both remote replicas silent");
        }
        catch (WriteTimeoutException expected)
        {
            assertEquals("only the local apply acknowledged", 1, expected.getReceivedAcknowledgements());
        }
        assertEquals(1, Coordinator.read().inlineWrites - before.inlineWrites);
    }

    @Test
    public void otherWritesKeepTheRequestPool()
    {
        PreparedStatement counter = session.prepare("UPDATE ks.counters SET c = c + 1 WHERE k = ?");
        PreparedStatement cas = session.prepare("INSERT INTO ks.tbl (k, v) VALUES (?, ?) IF NOT EXISTS");
        int keys = 10;
        int from = nextKey.getAndAdd(4 * keys);
        Coordinator before = Coordinator.read();
        for (int i = 0; i < keys; i++)
        {
            session.execute(counter.bind(i).setConsistencyLevel(ConsistencyLevel.QUORUM));
            session.execute(cas.bind(from + i, (from + i) * 100));
            session.execute(insert.bind(from + keys + i, (from + keys + i) * 100).setConsistencyLevel(ConsistencyLevel.ANY));
            BatchStatement logged = new BatchStatement(BatchStatement.Type.LOGGED);
            logged.add(insert.bind(from + 2 * keys + i, (from + 2 * keys + i) * 100));
            logged.add(insert.bind(from + 3 * keys + i, (from + 3 * keys + i) * 100));
            session.execute(logged.setConsistencyLevel(ConsistencyLevel.QUORUM));
        }
        Coordinator after = Coordinator.read();

        assertEquals("counter, LWT, CL ANY and batch writes are not coordinated on a loop", 0, after.inlineWrites - before.inlineWrites);
        assertEquals(4 * keys, after.fallbacks - before.fallbacks);
        assertEquals(1L, session.execute(session.prepare("SELECT c FROM ks.counters WHERE k = ?").bind(0)
                                                .setConsistencyLevel(ConsistencyLevel.QUORUM)).one().getLong(0));
        assertQuorumReads(from, 4 * keys);
    }
}
