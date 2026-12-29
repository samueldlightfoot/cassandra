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

import com.datastax.driver.core.ConsistencyLevel;
import com.datastax.driver.core.PreparedStatement;
import com.datastax.driver.core.Session;
import com.datastax.driver.core.policies.RoundRobinPolicy;
import com.datastax.driver.core.policies.WhiteListPolicy;

import org.junit.AfterClass;
import org.junit.BeforeClass;
import org.junit.Test;

import org.apache.cassandra.distributed.Cluster;
import org.apache.cassandra.net.OutboundConnections;
import org.apache.cassandra.net.ReplicaReadLoopRouter;
import org.apache.cassandra.net.ResponseLoopRouter;

import static org.apache.cassandra.config.CassandraRelevantProperties.ASYNC_COORDINATOR_READS;
import static org.apache.cassandra.config.CassandraRelevantProperties.CQL_ASYNC_REQUESTS;
import static org.apache.cassandra.config.CassandraRelevantProperties.CQL_INLINE_READS;
import static org.apache.cassandra.config.CassandraRelevantProperties.CQL_INTERNODE_LOOP_CONNECTIONS;
import static org.apache.cassandra.config.CassandraRelevantProperties.CQL_NATIVE_LOOPS;
import static org.apache.cassandra.config.CassandraRelevantProperties.CQL_QUORUM_INLINE_READS;
import static org.apache.cassandra.config.CassandraRelevantProperties.CQL_REPLICA_READS_ON_LOOP;
import static org.apache.cassandra.config.CassandraRelevantProperties.SUSPENDABLE_READS;
import static org.apache.cassandra.distributed.api.Feature.GOSSIP;
import static org.apache.cassandra.distributed.api.Feature.NATIVE_PROTOCOL;
import static org.apache.cassandra.distributed.api.Feature.NETWORK;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertTrue;

/**
 * Loop connections where they cannot all line up: node 1 runs 4 loops, node 2 runs 3, and node 3 has no native
 * transport, so no loops and no loop port. Reads stay correct; what misses is counted.
 */
public class InternodeLoopConnectionFallbackTest extends TestBaseImpl
{
    private static final int READS = 200;

    private static Cluster cluster;
    private static com.datastax.driver.core.Cluster driver;
    private static Session session;
    private static PreparedStatement select;

    @BeforeClass
    public static void setUpClass() throws Throwable
    {
        // Read once at class-init inside each instance, so each instance sees the values set before it starts
        CQL_ASYNC_REQUESTS.setString("true");
        CQL_INLINE_READS.setString("true");
        ASYNC_COORDINATOR_READS.setString("true");
        CQL_QUORUM_INLINE_READS.setString("true");
        CQL_REPLICA_READS_ON_LOOP.setString("true");
        SUSPENDABLE_READS.setString("true");
        CQL_INTERNODE_LOOP_CONNECTIONS.setString("true");

        cluster = Cluster.build(3)
                         .withConfig(c -> {
                             c.with(GOSSIP, NETWORK).set("dynamic_snitch", false).set("disk_access_mode", "standard");
                             if (c.num() != 3)
                                 c.with(NATIVE_PROTOCOL);
                         })
                         .createWithoutStarting();
        CQL_NATIVE_LOOPS.setString("4");
        cluster.get(1).startup();
        CQL_NATIVE_LOOPS.setString("3");
        cluster.get(2).startup();
        cluster.get(3).startup();
        init(cluster);

        driver = com.datastax.driver.core.Cluster.builder()
                                                 .addContactPoint(cluster.get(1).broadcastAddress().getHostString())
                                                 .withLoadBalancingPolicy(new WhiteListPolicy(new RoundRobinPolicy(),
                                                                                              Collections.singletonList(new InetSocketAddress(cluster.get(1).broadcastAddress().getAddress(), 9042))))
                                                 .build();
        session = driver.connect();
        session.execute("CREATE KEYSPACE ks WITH replication = {'class':'SimpleStrategy','replication_factor':3}");
        session.execute("CREATE TABLE ks.tbl (k int PRIMARY KEY, v int) WITH speculative_retry = 'NONE'");
        PreparedStatement insert = session.prepare("INSERT INTO ks.tbl (k, v) VALUES (?, ?)");
        for (int i = 0; i < READS; i++)
            session.execute(insert.bind(i, i * 100).setConsistencyLevel(ConsistencyLevel.ALL));
        select = session.prepare("SELECT v FROM ks.tbl WHERE k = ?");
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
            CQL_ASYNC_REQUESTS.reset();
            CQL_INLINE_READS.reset();
            ASYNC_COORDINATOR_READS.reset();
            CQL_QUORUM_INLINE_READS.reset();
            CQL_REPLICA_READS_ON_LOOP.reset();
            SUSPENDABLE_READS.reset();
            CQL_INTERNODE_LOOP_CONNECTIONS.reset();
            CQL_NATIVE_LOOPS.reset();
        }
    }

    @Test
    public void readsStayCorrectAndMissesAreCounted() throws Throwable
    {
        // Lets every loop connection that can be established come up (a failed connect retries after a second)
        for (int pass = 0; pass < 3; pass++)
        {
            readAll();
            Thread.sleep(1100);
        }

        long[] node1Before = node1Counts();
        long[] node2Before = node2Counts();
        readAll();
        long[] node1 = minus(node1Counts(), node1Before);
        long[] node2 = minus(node2Counts(), node2Before);

        assertTrue("node 3 has no loop port, so node 1's reads to it use the shared connections", node1[1] > 0);
        assertTrue("node 1's reads to node 2 use loop connections", node1[0] > 0);
        assertTrue("node 2 replies on its loop connections", node2[0] > 0);
        assertEquals("with 4 loops against 3, steering still binds its ports", 0, node1[2] + node2[2]);
        assertTrue("replies land on node 1's loops by node 2's loop count, so some miss their request's loop",
                   node1[4] < node1[3]);
        long node3LoopReads = cluster.get(3).callOnInstance(() -> ReplicaReadLoopRouter.routedCount());
        assertEquals("node 3 has no loops: its replica reads run on the stage", 0, node3LoopReads);
    }

    private void readAll()
    {
        for (int i = 0; i < READS; i++)
            assertEquals(i * 100, session.execute(select.bind(i).setConsistencyLevel(ConsistencyLevel.QUORUM)).one().getInt(0));
    }

    /** Loop-connection sends, fallbacks and steer misses; routed responses and those on their own loop. */
    private static long[] node1Counts()
    {
        return cluster.get(1).callOnInstance(() -> new long[]{
            OutboundConnections.loopSendCount(),
            OutboundConnections.loopFallbackCount(),
            OutboundConnections.loopSteerMissCount(),
            ResponseLoopRouter.routedCount(),
            ResponseLoopRouter.ownLoopCount()
        });
    }

    private static long[] node2Counts()
    {
        return cluster.get(2).callOnInstance(() -> new long[]{
            OutboundConnections.loopSendCount(),
            OutboundConnections.loopFallbackCount(),
            OutboundConnections.loopSteerMissCount()
        });
    }

    private static long[] minus(long[] after, long[] before)
    {
        long[] delta = new long[after.length];
        for (int i = 0; i < after.length; i++)
            delta[i] = after[i] - before[i];
        return delta;
    }
}
