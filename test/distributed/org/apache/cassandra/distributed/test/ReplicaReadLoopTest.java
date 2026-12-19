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
import java.util.Collections;
import java.util.List;

import com.datastax.driver.core.ConsistencyLevel;
import com.datastax.driver.core.PreparedStatement;
import com.datastax.driver.core.Session;
import com.datastax.driver.core.policies.RoundRobinPolicy;
import com.datastax.driver.core.policies.WhiteListPolicy;

import org.junit.AfterClass;
import org.junit.BeforeClass;
import org.junit.Test;

import org.apache.cassandra.cache.ChunkCache;
import org.apache.cassandra.concurrent.ExecutorLocals;
import org.apache.cassandra.db.Keyspace;
import org.apache.cassandra.db.SinglePartitionReadCommand;
import org.apache.cassandra.db.marshal.Int32Type;
import org.apache.cassandra.distributed.Cluster;
import org.apache.cassandra.net.Message;
import org.apache.cassandra.net.ReplicaReadLoopRouter;
import org.apache.cassandra.net.Verb;
import org.apache.cassandra.schema.TableMetadata;
import org.apache.cassandra.transport.NativeLoops;
import org.apache.cassandra.utils.FBUtilities;

import jdk.jfr.consumer.RecordedEvent;

import static org.apache.cassandra.config.CassandraRelevantProperties.CQL_REPLICA_READS_ON_LOOP;
import static org.apache.cassandra.config.CassandraRelevantProperties.SUSPENDABLE_READS;
import static org.apache.cassandra.distributed.api.Feature.GOSSIP;
import static org.apache.cassandra.distributed.api.Feature.NATIVE_PROTOCOL;
import static org.apache.cassandra.distributed.api.Feature.NETWORK;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertTrue;

/**
 * Replica-side reads (a peer's READ_REQ) on native-transport event loops, over real Netty internode connections:
 * in-JVM delivery skips {@code InboundMessageHandler}, where production routes them.
 */
public class ReplicaReadLoopTest extends TestBaseImpl
{
    private static final int READS = 200;

    private static Cluster cluster;
    private static com.datastax.driver.core.Cluster driver;
    private static Session session;

    @BeforeClass
    public static void setUpClass() throws Throwable
    {
        // Read once at class-init inside each instance, so they must be set before the instances start
        CQL_REPLICA_READS_ON_LOOP.setString("true");
        SUSPENDABLE_READS.setString("true");

        cluster = init(Cluster.build(3)
                              .withConfig(c -> c.with(NATIVE_PROTOCOL, GOSSIP, NETWORK)
                                                .set("dynamic_snitch", false)
                                                .set("disk_access_mode", "standard"))
                              .start());
        // Every request goes to node 1, so replica reads arrive on nodes 2 and 3
        driver = com.datastax.driver.core.Cluster.builder()
                                                 .addContactPoint(cluster.get(1).broadcastAddress().getHostString())
                                                 .withLoadBalancingPolicy(new WhiteListPolicy(new RoundRobinPolicy(),
                                                                                              Collections.singletonList(new InetSocketAddress(cluster.get(1).broadcastAddress().getAddress(), 9042))))
                                                 .build();
        session = driver.connect();
        session.execute("CREATE KEYSPACE ks WITH replication = {'class':'SimpleStrategy','replication_factor':3}");
        session.execute("CREATE TABLE ks.tbl (k int PRIMARY KEY, v int) WITH speculative_retry = 'NONE'");
        session.execute("CREATE TABLE ks.cold (k int PRIMARY KEY, v int) WITH speculative_retry = 'NONE'");
        PreparedStatement tbl = session.prepare("INSERT INTO ks.tbl (k, v) VALUES (?, ?)");
        PreparedStatement cold = session.prepare("INSERT INTO ks.cold (k, v) VALUES (?, ?)");
        for (int i = 0; i < READS; i++)
        {
            session.execute(tbl.bind(i, i * 100).setConsistencyLevel(ConsistencyLevel.ALL));
            session.execute(cold.bind(i, i * 7).setConsistencyLevel(ConsistencyLevel.ALL));
        }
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
            CQL_REPLICA_READS_ON_LOOP.reset();
            SUSPENDABLE_READS.reset();
        }
    }

    @Test
    public void replicaReadsRunOnTheLoopsWithoutBlocking() throws Throwable
    {
        PreparedStatement select = session.prepare("SELECT v FROM ks.tbl WHERE k = ?");
        // Keeps first-use work out of the recording
        for (int i = 0; i < 20; i++)
            session.execute(select.bind(i).setConsistencyLevel(ConsistencyLevel.QUORUM));

        long[] before = replicaCounts();
        List<RecordedEvent> blocked = EventLoopBlockingDetector.onClientLoops(() -> {
            for (int i = 0; i < READS; i++)
                assertEquals(i * 100, session.execute(select.bind(i).setConsistencyLevel(ConsistencyLevel.QUORUM)).one().getInt(0));
        });
        long[] after = replicaCounts();

        // A QUORUM read coordinated by a replica asks at least one other replica
        assertTrue("replica reads run on the loops", after[0] - before[0] >= READS);
        assertEquals("no replica read gave up: the data is in memtables", 0, after[2] - before[2]);
        assertEquals(0, after[3] - before[3]);
        assertEquals("an event loop blocked: " + blocked, 0, blocked.size());
    }

    @Test
    public void coldReplicaReadsGiveUpAndAreRedoneOnTheStage()
    {
        cluster.forEach(i -> i.flush("ks"));
        for (int node = 2; node <= 3; node++)
            cluster.get(node).runOnInstance(() -> {
                // Without a chunk cache nothing on disk is cached: every sstable read gives up
                if (ChunkCache.instance != null)
                    ChunkCache.instance.clear();
            });

        long[] before = replicaCounts();
        PreparedStatement select = session.prepare("SELECT v FROM ks.cold WHERE k = ?");
        for (int i = 0; i < 50; i++)
            assertEquals(i * 7, session.execute(select.bind(i).setConsistencyLevel(ConsistencyLevel.QUORUM)).one().getInt(0));
        long[] after = replicaCounts();

        assertTrue("reads of uncached sstables give up their loop", after[2] - before[2] > 0);
    }

    @Test
    public void aFailingReadOnALoopIsContained()
    {
        long routedBefore = replicaCounts()[0];
        boolean loopsStillRun = cluster.get(2).callOnInstance(() -> {
            TableMetadata table = Keyspace.open("ks").getColumnFamilyStore("tbl").metadata();
            SinglePartitionReadCommand read = SinglePartitionReadCommand.fullPartitionRead(table, FBUtilities.nowInSeconds(),
                                                                                           table.partitioner.decorateKey(Int32Type.instance.decompose(1)));
            Message<SinglePartitionReadCommand> message = Message.out(Verb.READ_REQ, read);
            boolean routed = ReplicaReadLoopRouter.tryRoute(message, ExecutorLocals.create(null), () -> {
                throw new RuntimeException("injected replica-read failure");
            });
            if (!routed)
                return false;
            // Every loop must still run work after the failure
            for (io.netty.util.concurrent.EventExecutor loop : NativeLoops.loops())
                loop.submit(() -> {}).syncUninterruptibly();
            return true;
        });
        assertTrue("the failure stayed inside the routed task and the loops kept running", loopsStillRun);
        assertTrue(replicaCounts()[0] > routedBefore);

        // Connections between the nodes are intact: replica reads still succeed
        PreparedStatement select = session.prepare("SELECT v FROM ks.tbl WHERE k = ?");
        assertEquals(100, session.execute(select.bind(1).setConsistencyLevel(ConsistencyLevel.ALL)).one().getInt(0));
    }

    /** Routed, skipped, gave up and fallback counts, summed over nodes 2 and 3. */
    private static long[] replicaCounts()
    {
        long[] sum = new long[4];
        for (int node = 2; node <= 3; node++)
        {
            long[] v = cluster.get(node).callOnInstance(() -> new long[]{
                ReplicaReadLoopRouter.routedCount(),
                ReplicaReadLoopRouter.skippedCount(),
                ReplicaReadLoopRouter.gaveUpCount(),
                ReplicaReadLoopRouter.fallbackCount()
            });
            for (int i = 0; i < 4; i++)
                sum[i] += v[i];
        }
        return sum;
    }
}
