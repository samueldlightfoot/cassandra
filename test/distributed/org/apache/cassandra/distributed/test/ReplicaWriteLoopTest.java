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
import java.util.List;

import com.datastax.driver.core.ConsistencyLevel;
import com.datastax.driver.core.PreparedStatement;

import org.junit.BeforeClass;
import org.junit.Test;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import jdk.jfr.consumer.RecordedEvent;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertTrue;

/** Where replica writes run, and that each applies once, as they arrive on loop and shared connections. */
public class ReplicaWriteLoopTest extends ReplicaWriteLoopTestBase
{
    private static final Logger logger = LoggerFactory.getLogger(ReplicaWriteLoopTest.class);
    private static final int WRITES = 200;

    @BeforeClass
    public static void setUpClass() throws Throwable
    {
        startCluster("tbl", "big");
    }

    @Test
    public void writesFromLoopsApplyOnTheArrivalLoopsAndQuorumReadsSeeThem() throws Throwable
    {
        int from = nextKey.getAndAdd(WRITES);
        long[] before = replicaCounts("tbl");
        List<RecordedEvent> blocked = EventLoopBlockingDetector.onClientLoops(() -> writeFromLoops("tbl", from, WRITES, 16));
        long[] after = replicaCounts("tbl");

        assertEquals("every write runs on the loop it arrived on, on both replicas", 2 * WRITES, after[0] - before[0]);
        assertEquals(0, after[1] - before[1]);
        assertEquals("applied once per replica", 2 * WRITES, after[2] - before[2]);
        long repliesBack = after[5] - before[5], continuations = after[6] - before[6], gaveUp = after[3] - before[3];
        // A write the stage finished is acknowledged from the stage, on a shared connection
        assertEquals("acknowledged from the arrival loop unless the stage finished it: replies back " + repliesBack + ", continuations " + continuations + ", gave up " + gaveUp,
                     2 * WRITES, repliesBack + continuations + gaveUp);
        assertEquals("an event loop blocked: " + blocked, 0, blocked.size());
        logger.info("Replies back {}, continuations {}, gave up {}", repliesBack, continuations, gaveUp);
        assertQuorumReads("tbl", from, WRITES);
    }

    @Test
    public void aMutationOverTheLargeMessageThresholdTakesTheStage()
    {
        int key = nextKey.getAndIncrement();
        long[] before = replicaCounts("big");
        writeFromLoops("big", key, 1, 100 << 10);
        long[] after = replicaCounts("big");

        assertEquals("large messages never use a loop connection", 0, after[0] - before[0]);
        assertEquals(2, after[2] - before[2]);
        assertQuorumReads("big", key, 1);
    }

    @Test
    public void writesArrivingOnSharedConnectionsTakeTheStage()
    {
        int from = nextKey.getAndAdd(20);
        long[] before = replicaCounts("tbl");
        InetSocketAddress[] peers = peers();
        cluster.get(1).runOnInstance(() -> send("tbl", from, 10, 16, peers, false));
        PreparedStatement insert = session.prepare("INSERT INTO ks.tbl (k, n, v) VALUES (?, ?, ?)");
        for (int k = from + 10; k < from + 20; k++)
            session.execute(insert.bind(k, k, value(k, 16)).setConsistencyLevel(ConsistencyLevel.QUORUM));
        long[] after = replicaCounts("tbl");

        assertEquals("shared-connection arrivals are never moved onto a loop", 0, after[0] - before[0]);
        assertEquals(0, after[1] - before[1]);
        assertEquals(2 * 20, after[2] - before[2]);
        assertQuorumReads("tbl", from, 20);
    }

    @Test
    public void aForcedGiveUpAppliesOncePerReplica()
    {
        int count = 50;
        int from = nextKey.getAndAdd(count);
        for (int node = 2; node <= 3; node++)
            cluster.get(node).runOnInstance(() -> ForcedSyncLag.remaining.set(count));
        long[] before = replicaCounts("tbl");
        writeFromLoops("tbl", from, count, 16);
        long[] after = replicaCounts("tbl");

        assertEquals(2 * count, after[0] - before[0]);
        assertEquals("every routed write gave up", 2 * count, after[3] - before[3]);
        assertEquals("applied once per replica", 2 * count, after[2] - before[2]);
        long logged = after[4] - before[4];
        assertTrue("logged once per replica, not twice: " + logged, logged >= 2 * count && logged < 4 * count);
        assertQuorumReads("tbl", from, count);
    }
}
