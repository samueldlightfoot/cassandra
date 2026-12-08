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
import org.junit.FixMethodOrder;
import org.junit.Test;
import org.junit.runners.MethodSorters;

import org.apache.cassandra.distributed.Cluster;
import org.apache.cassandra.net.OutboundConnections;

import jdk.jfr.consumer.RecordedEvent;

import static org.apache.cassandra.config.CassandraRelevantProperties.ASYNC_COORDINATOR_READS;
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
 * Native-transport loops sending reads and read replies on their own internode connections, over real Netty: the
 * coordinator's loop sends READ_REQ and the replica's loop sends READ_RSP.
 */
// The restart flushes node 3's data to sstables its loops would give up reading uncached, so it runs last
@FixMethodOrder(MethodSorters.NAME_ASCENDING)
public class InternodeLoopConnectionTest extends TestBaseImpl
{
    private static final int READS = 200;

    private static Cluster cluster;
    private static com.datastax.driver.core.Cluster driver;
    private static Session session;
    private static PreparedStatement select;

    @BeforeClass
    public static void setUpClass() throws Throwable
    {
        // Read once at class-init inside each instance, so they must be set before the instances start
        CQL_INLINE_READS.setString("true");
        ASYNC_COORDINATOR_READS.setString("true");
        CQL_QUORUM_INLINE_READS.setString("true");
        CQL_REPLICA_READS_ON_LOOP.setString("true");
        SUSPENDABLE_READS.setString("true");
        CQL_INTERNODE_LOOP_CONNECTIONS.setString("true");
        CQL_NATIVE_LOOPS.setString("4");

        cluster = init(Cluster.build(3)
                              .withConfig(c -> c.with(NATIVE_PROTOCOL, GOSSIP, NETWORK)
                                                .set("dynamic_snitch", false))
                              .start());
        // Every request goes to node 1, so it sends the reads and nodes 2 and 3 send the replies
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
    public void readsAndRepliesTravelOnTheirLoopsConnections() throws Throwable
    {
        awaitLoopConnections();

        long[] before = loopCounts();
        List<RecordedEvent> blocked = EventLoopBlockingDetector.onClientLoops(this::readAll);
        long[] after = loopCounts();

        assertTrue("each read sends a request and gets a reply on loop connections: " + (after[0] - before[0]),
                   after[0] - before[0] >= 2 * READS);
        assertEquals("established loop connections are always used", 0, after[1] - before[1]);
        assertEquals("an event loop blocked: " + blocked, 0, blocked.size());
    }

    @Test
    public void readsSurviveAPeerRestart() throws Throwable
    {
        awaitLoopConnections();

        cluster.get(3).shutdown().get();
        readAll();
        cluster.get(3).startup();
        readAll();

        // The restarted peer's loops connect again and are used again
        awaitLoopConnections();
    }

    private void readAll()
    {
        for (int i = 0; i < READS; i++)
            assertEquals(i * 100, session.execute(select.bind(i).setConsistencyLevel(ConsistencyLevel.QUORUM)).one().getInt(0));
    }

    /** Read until a full pass falls back to the shared connections nowhere: every loop that sends has connected. */
    private void awaitLoopConnections() throws InterruptedException
    {
        for (int pass = 0; pass < 20; pass++)
        {
            long fallbacks = loopCounts()[1];
            readAll();
            if (loopCounts()[1] == fallbacks)
                return;
            // A failed connect waits a second before the next try
            Thread.sleep(1100);
        }
        throw new AssertionError("loop connections never all established");
    }

    /** Loop-connection sends and fallbacks, summed over the nodes. */
    private static long[] loopCounts()
    {
        long[] sum = new long[2];
        for (int node = 1; node <= 3; node++)
        {
            long[] v = cluster.get(node).callOnInstance(() -> new long[]{
                OutboundConnections.loopSendCount(),
                OutboundConnections.loopFallbackCount()
            });
            sum[0] += v[0];
            sum[1] += v[1];
        }
        return sum;
    }
}
