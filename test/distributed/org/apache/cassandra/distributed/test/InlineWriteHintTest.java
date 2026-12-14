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

import java.util.List;

import org.junit.BeforeClass;
import org.junit.Test;

import org.apache.cassandra.distributed.shared.ClusterUtils;

import jdk.jfr.consumer.RecordedEvent;

import static org.junit.Assert.assertEquals;

/** Inline writes with a replica down: hints are queued off the loop, once per write, even when the local apply redoes. */
public class InlineWriteHintTest extends InlineWriteTestBase
{
    @BeforeClass
    public static void setUpClass() throws Throwable
    {
        startCluster();
        awaitLoopConnections();
        ClusterUtils.stopUnchecked(cluster.get(3));
        ClusterUtils.awaitRingStatus(cluster.get(1), cluster.get(3), "Down");
    }

    @Test
    public void aDownReplicaIsHintedOnceWithoutBlockingTheLoop() throws Throwable
    {
        // Keeps first-use work (class loading, the down host's hint store) out of the recording
        cluster.get(1).runOnInstance(() -> ReplicaWriteLoopTestBase.ForcedSyncLag.remaining.set(5));
        write(nextKey.getAndAdd(20), 20, 4);

        int count = 60;
        int from = nextKey.getAndAdd(count);
        Coordinator before = Coordinator.read();
        long[] applied = { applied(1), applied(2) };
        // Half the local applies give up and are redone on the stage
        cluster.get(1).runOnInstance(() -> ReplicaWriteLoopTestBase.ForcedSyncLag.remaining.set(count / 2));
        List<RecordedEvent> blocked;
        try
        {
            blocked = EventLoopBlockingDetector.onClientLoops(() -> write(from, count, 4));
        }
        finally
        {
            cluster.get(1).runOnInstance(() -> ReplicaWriteLoopTestBase.ForcedSyncLag.remaining.set(0));
        }

        Coordinator after = Coordinator.read();
        // Hints are written on the mutation stage after the write is answered
        for (int i = 0; i < 100 && after.hints - before.hints < count; i++)
        {
            Thread.sleep(100);
            after = Coordinator.read();
        }

        assertEquals(count, after.inlineWrites - before.inlineWrites);
        assertEquals(count / 2, after.localGiveUps - before.localGiveUps);
        assertEquals("one hint per write for the down replica", count, after.hints - before.hints);
        assertEquals("applied once on node 1", count, applied(1) - applied[0]);
        assertEquals("applied once on node 2", count, applied(2) - applied[1]);
        assertEquals("an event loop blocked: " + blocked, 0, blocked.size());
        assertQuorumReads(from, count);
    }
}
