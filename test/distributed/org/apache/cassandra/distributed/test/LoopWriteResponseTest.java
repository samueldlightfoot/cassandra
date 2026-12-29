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
import com.datastax.driver.core.exceptions.WriteTimeoutException;
import com.datastax.driver.core.policies.RoundRobinPolicy;
import com.datastax.driver.core.policies.WhiteListPolicy;

import org.junit.After;
import org.junit.AfterClass;
import org.junit.BeforeClass;
import org.junit.Test;

import org.apache.cassandra.distributed.Cluster;
import org.apache.cassandra.net.ResponseLoopRouter;
import org.apache.cassandra.net.Verb;
import org.apache.cassandra.service.StorageProxy;

import jdk.jfr.consumer.RecordedEvent;

import static org.apache.cassandra.config.CassandraRelevantProperties.CQL_ASYNC_REQUESTS;
import static org.apache.cassandra.config.CassandraRelevantProperties.CQL_WRITE_RESPONSES_ON_LOOP;
import static org.apache.cassandra.distributed.api.Feature.GOSSIP;
import static org.apache.cassandra.distributed.api.Feature.NATIVE_PROTOCOL;
import static org.apache.cassandra.distributed.api.Feature.NETWORK;
import static org.apache.cassandra.distributed.shared.AssertUtils.assertRows;
import static org.apache.cassandra.distributed.shared.AssertUtils.row;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertTrue;
import static org.junit.Assert.fail;

/**
 * Client writes whose replica acknowledgements are delivered to the request's event loop, over real Netty on both the
 * client and internode sides. In-JVM message delivery skips {@code InboundMessageHandler}, so it would not exercise
 * the routing this tests.
 */
public class LoopWriteResponseTest extends TestBaseImpl
{
    private static final int WRITES = 200;

    private static Cluster cluster;
    private static com.datastax.driver.core.Cluster driver;
    private static Session session;

    @BeforeClass
    public static void setUpClass() throws Throwable
    {
        // Read once at class-init inside each instance, so it must be set before the instances start
        CQL_ASYNC_REQUESTS.setString("true");
        CQL_WRITE_RESPONSES_ON_LOOP.setString("true");

        cluster = init(Cluster.build(3)
                              .withConfig(c -> c.with(NATIVE_PROTOCOL, GOSSIP, NETWORK)
                                                .set("write_request_timeout", "1000ms"))
                              .start());
        // Every request goes to node 1, the coordinator under test
        driver = com.datastax.driver.core.Cluster.builder()
                                                 .addContactPoint(cluster.get(1).broadcastAddress().getHostString())
                                                 .withLoadBalancingPolicy(new WhiteListPolicy(new RoundRobinPolicy(),
                                                                                              Collections.singletonList(new InetSocketAddress(cluster.get(1).broadcastAddress().getAddress(), 9042))))
                                                 .build();
        session = driver.connect();
        session.execute("CREATE KEYSPACE ks WITH replication = {'class':'SimpleStrategy','replication_factor':3}");
        session.execute("CREATE TABLE ks.tbl (k int PRIMARY KEY, v int)");
        session.execute("CREATE TABLE ks.counters (k int PRIMARY KEY, c counter)");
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
            CQL_WRITE_RESPONSES_ON_LOOP.reset();
        }
    }

    @After
    public void resetFilters()
    {
        cluster.filters().reset();
    }

    @Test
    public void quorumWritesCompleteOnTheirEventLoopWithoutBlocking() throws Throwable
    {
        PreparedStatement insert = session.prepare("INSERT INTO ks.tbl (k, v) VALUES (?, ?)");
        // Keeps first-use work out of the recording
        for (int i = 0; i < 20; i++)
            session.execute(insert.bind(-i - 1, 0).setConsistencyLevel(i % 2 == 0 ? ConsistencyLevel.QUORUM : ConsistencyLevel.LOCAL_QUORUM));

        Counts before = Counts.read();
        List<RecordedEvent> blocked = EventLoopBlockingDetector.onClientLoops(() -> {
            for (int i = 0; i < WRITES; i++)
            {
                ConsistencyLevel cl = i % 2 == 0 ? ConsistencyLevel.QUORUM : ConsistencyLevel.LOCAL_QUORUM;
                session.execute(insert.bind(i, i * 100).setConsistencyLevel(cl));
            }
        });
        Counts after = Counts.read();

        assertEquals("every write completes on its event loop", WRITES, after.completedOnLoop - before.completedOnLoop);
        assertTrue("replica acknowledgements reach the event loop, not the response stage",
                   after.routed - before.routed >= WRITES);
        assertEquals(0, after.fallbacks - before.fallbacks);
        assertEquals("an event loop blocked: " + blocked, 0, blocked.size());
        for (int node = 1; node <= 3; node++)
            assertRows(cluster.get(node).executeInternal("SELECT v FROM ks.tbl WHERE k = ?", WRITES - 1), row((WRITES - 1) * 100));
    }

    @Test
    public void quorumWritesSurviveASilentReplica()
    {
        cluster.filters().verbs(Verb.MUTATION_REQ.id).from(1).to(3).drop();
        PreparedStatement insert = session.prepare("INSERT INTO ks.tbl (k, v) VALUES (?, ?)");
        Counts before = Counts.read();
        for (int i = 0; i < 50; i++)
            session.execute(insert.bind(1000 + i, i).setConsistencyLevel(ConsistencyLevel.QUORUM));
        Counts after = Counts.read();
        // With node 3 silent the second ack is node 2's or node 1's own apply; the latter completes the write on the
        // mutation stage, not the loop, so a few of the 50 may
        assertTrue("most writes complete on their loop", after.completedOnLoop - before.completedOnLoop >= 40);
        for (int i = 0; i < 50; i++)
            assertRows(cluster.get(2).executeInternal("SELECT v FROM ks.tbl WHERE k = ?", 1000 + i), row(i));
    }

    @Test
    public void writeTimesOutWithBothRemoteReplicasSilent()
    {
        cluster.filters().verbs(Verb.MUTATION_REQ.id).from(1).to(2, 3).drop();
        try
        {
            session.execute(session.prepare("INSERT INTO ks.tbl (k, v) VALUES (?, ?)").bind(2000, 0)
                                   .setConsistencyLevel(ConsistencyLevel.QUORUM));
            fail("QUORUM must time out with both remote replicas silent");
        }
        catch (WriteTimeoutException expected)
        {
            assertEquals(1, expected.getReceivedAcknowledgements());
        }
    }

    @Test
    public void otherWritePathsKeepTheResponseStage()
    {
        Counts before = Counts.read();
        PreparedStatement counter = session.prepare("UPDATE ks.counters SET c = c + 1 WHERE k = ?");
        PreparedStatement cas = session.prepare("INSERT INTO ks.tbl (k, v) VALUES (?, ?) IF NOT EXISTS");
        for (int i = 0; i < 10; i++)
        {
            session.execute(counter.bind(i).setConsistencyLevel(ConsistencyLevel.QUORUM));
            session.execute(cas.bind(3000 + i, i));
            session.execute("BEGIN BATCH INSERT INTO ks.tbl (k, v) VALUES (" + (4000 + i) + ", 1); " +
                            "INSERT INTO ks.tbl (k, v) VALUES (" + (5000 + i) + ", 1); APPLY BATCH");
        }
        Counts after = Counts.read();
        assertEquals("counter, Paxos and logged batch writes must not name the loop", 0, after.routed - before.routed);
        assertEquals(0, after.completedOnLoop - before.completedOnLoop);
        assertEquals(1L, session.execute(session.prepare("SELECT c FROM ks.counters WHERE k = ?").bind(0)
                                            .setConsistencyLevel(ConsistencyLevel.QUORUM)).one().getLong(0));
    }

    /** Node 1's per-request counters, read together. */
    private static final class Counts
    {
        long completedOnLoop, routed, fallbacks;

        static Counts read()
        {
            Counts c = new Counts();
            long[] v = cluster.get(1).callOnInstance(() -> new long[]{
                StorageProxy.writesCompletedOnLoopCount(),
                ResponseLoopRouter.routedCount(),
                ResponseLoopRouter.fallbackCount()
            });
            c.completedOnLoop = v[0];
            c.routed = v[1];
            c.fallbacks = v[2];
            return c;
        }
    }
}
