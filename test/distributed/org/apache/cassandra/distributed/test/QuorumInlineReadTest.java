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
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.locks.LockSupport;

import com.datastax.driver.core.ConsistencyLevel;
import com.datastax.driver.core.PreparedStatement;
import com.datastax.driver.core.Session;
import com.datastax.driver.core.exceptions.ReadTimeoutException;
import com.datastax.driver.core.policies.RoundRobinPolicy;
import com.datastax.driver.core.policies.WhiteListPolicy;

import jdk.jfr.Recording;
import jdk.jfr.consumer.RecordedEvent;
import jdk.jfr.consumer.RecordedThread;
import jdk.jfr.consumer.RecordingFile;

import org.junit.After;
import org.junit.AfterClass;
import org.junit.BeforeClass;
import org.junit.Test;

import org.apache.cassandra.db.Keyspace;
import org.apache.cassandra.distributed.Cluster;
import org.apache.cassandra.net.ResponseLoopRouter;
import org.apache.cassandra.net.Verb;
import org.apache.cassandra.service.StorageProxy;
import org.apache.cassandra.transport.CqlShardRouter;

import static org.apache.cassandra.config.CassandraRelevantProperties.ASYNC_COORDINATOR_READS;
import static org.apache.cassandra.config.CassandraRelevantProperties.CQL_INLINE_READS;
import static org.apache.cassandra.config.CassandraRelevantProperties.CQL_QUORUM_INLINE_READS;
import static org.apache.cassandra.distributed.api.Feature.GOSSIP;
import static org.apache.cassandra.distributed.api.Feature.NATIVE_PROTOCOL;
import static org.apache.cassandra.distributed.api.Feature.NETWORK;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertTrue;
import static org.junit.Assert.fail;

/**
 * QUORUM inline reads over real Netty on both the client and internode sides. In-JVM message delivery skips
 * {@code InboundMessageHandler}, so it would not exercise the response routing this tests.
 */
public class QuorumInlineReadTest extends TestBaseImpl
{
    private static final int ROWS = 200;
    /** Netty's default name for the native-transport worker loops; internode loops are named Messaging-EventLoop. */
    private static final String CLIENT_LOOP_PREFIX = "nioEventLoopGroup-";

    private static Cluster cluster;
    private static com.datastax.driver.core.Cluster driver;
    private static Session session;

    @BeforeClass
    public static void setUpClass() throws Throwable
    {
        // Read once at class-init inside each instance, so they must be set before the instances start
        CQL_INLINE_READS.setString("true");
        ASYNC_COORDINATOR_READS.setString("true");
        CQL_QUORUM_INLINE_READS.setString("true");

        cluster = init(Cluster.build(3)
                              .withConfig(c -> c.with(NATIVE_PROTOCOL, GOSSIP, NETWORK)
                                                .set("read_request_timeout", "1000ms"))
                              .start());
        // Every request goes to node 1, the coordinator under test
        driver = com.datastax.driver.core.Cluster.builder()
                                                 .addContactPoint(cluster.get(1).broadcastAddress().getHostString())
                                                 .withLoadBalancingPolicy(new WhiteListPolicy(new RoundRobinPolicy(),
                                                                                              Collections.singletonList(new InetSocketAddress(cluster.get(1).broadcastAddress().getAddress(), 9042))))
                                                 .build();
        session = driver.connect();
        session.execute("CREATE KEYSPACE ks WITH replication = {'class':'SimpleStrategy','replication_factor':3}");
        session.execute("CREATE TABLE ks.tbl (k int PRIMARY KEY, v int) WITH speculative_retry = 'NONE'");
        PreparedStatement insert = session.prepare("INSERT INTO ks.tbl (k, v) VALUES (?, ?)");
        for (int i = 0; i < ROWS; i++)
            session.execute(insert.bind(i, i * 100).setConsistencyLevel(ConsistencyLevel.ALL));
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
        }
    }

    @After
    public void resetFilters()
    {
        cluster.filters().reset();
    }

    @Test
    public void quorumReadsFinishOnTheirEventLoopWithoutBlocking() throws Throwable
    {
        PreparedStatement select = session.prepare("SELECT v FROM ks.tbl WHERE k = ?");
        // Loads this path's classes, whose jar reads would otherwise show as file reads on the loop
        for (int i = 0; i < 20; i++)
            session.execute(select.bind(i).setConsistencyLevel(i % 2 == 0 ? ConsistencyLevel.QUORUM : ConsistencyLevel.LOCAL_QUORUM));

        Counts before = Counts.read();
        List<RecordedEvent> blocked = onClientLoops(() -> {
            for (int i = 0; i < ROWS; i++)
            {
                ConsistencyLevel cl = i % 2 == 0 ? ConsistencyLevel.QUORUM : ConsistencyLevel.LOCAL_QUORUM;
                assertEquals(i * 100, session.execute(select.bind(i).setConsistencyLevel(cl)).one().getInt(0));
            }
        });
        Counts after = Counts.read();

        assertEquals("every read passes the QUORUM gate", ROWS, after.quorumInline - before.quorumInline);
        assertEquals("every read finishes on its event loop", ROWS, after.finishedOnLoop - before.finishedOnLoop);
        assertTrue("replica replies reach the event loop, not the response stage",
                   after.routedResponses - before.routedResponses >= ROWS);
        assertEquals(0, after.routerFallbacks - before.routerFallbacks);
        assertEquals(0, after.repaired - before.repaired);
        assertEquals(0, after.loopRejected - before.loopRejected);
        assertEquals("no read resumes on the request pool", 0, after.resumedOnPool - before.resumedOnPool);
        assertEquals("an event loop blocked: " + blocked, 0, blocked.size());
    }

    @Test
    public void blockingDetectorSeesAParkOnAClientLoopThread() throws Throwable
    {
        List<RecordedEvent> blocked = onClientLoops(() -> {
            Thread parker = new Thread(() -> LockSupport.parkNanos(TimeUnit.MILLISECONDS.toNanos(20)), CLIENT_LOOP_PREFIX + "detector-check");
            parker.start();
            parker.join();
        });
        assertTrue("the detector must catch a park, or its silence above proves nothing", blocked.size() > 0);
    }

    @Test
    public void digestMismatchRepairsOnTheRequestPool()
    {
        session.execute("CREATE TABLE IF NOT EXISTS ks.mismatch (k int PRIMARY KEY, v int)");
        // Three distinct versions, so any two replicas a QUORUM read contacts disagree
        for (int node = 1; node <= 3; node++)
            cluster.get(node).executeInternal("INSERT INTO ks.mismatch (k, v) VALUES (1, ?) USING TIMESTAMP ?", node, (long) node);

        Counts before = Counts.read();
        int v = session.execute(session.prepare("SELECT v FROM ks.mismatch WHERE k = ?").bind(1)
                                       .setConsistencyLevel(ConsistencyLevel.QUORUM)).one().getInt(0);
        Counts after = Counts.read();

        assertTrue("the newest contacted version wins, got " + v, v == 2 || v == 3);
        assertEquals(1, after.quorumInline - before.quorumInline);
        assertEquals("the mismatch hands its repair to the request pool once", 1, after.repaired - before.repaired);
        assertEquals(0, after.finishedOnLoop - before.finishedOnLoop);
    }

    @Test
    public void readTimesOutFromTheEventLoopDeadline()
    {
        cluster.filters().verbs(Verb.READ_RSP.id).from(2, 3).to(1).drop();
        PreparedStatement select = session.prepare("SELECT v FROM ks.tbl WHERE k = ?");
        Counts before = Counts.read();
        try
        {
            session.execute(select.bind(1).setConsistencyLevel(ConsistencyLevel.QUORUM));
            fail("QUORUM must time out with both remote replicas silent");
        }
        catch (ReadTimeoutException expected)
        {
            assertEquals(1, expected.getReceivedAcknowledgements());
        }
        Counts after = Counts.read();
        assertEquals(1, after.quorumInline - before.quorumInline);
        assertEquals(0, after.loopRejected - before.loopRejected);
        assertEquals(0, after.resumedOnPool - before.resumedOnPool);
    }

    @Test
    public void speculationRescuesASilentReplica()
    {
        session.execute("CREATE TABLE IF NOT EXISTS ks.spec (k int PRIMARY KEY, v int) WITH speculative_retry = '10ms'");
        PreparedStatement insert = session.prepare("INSERT INTO ks.spec (k, v) VALUES (?, ?)");
        for (int i = 0; i < 50; i++)
            session.execute(insert.bind(i, i).setConsistencyLevel(ConsistencyLevel.ALL));

        cluster.filters().verbs(Verb.READ_RSP.id).from(2).to(1).drop();
        PreparedStatement select = session.prepare("SELECT v FROM ks.spec WHERE k = ?");
        Counts before = Counts.read();
        for (int i = 0; i < 50; i++)
            assertEquals(i, session.execute(select.bind(i).setConsistencyLevel(ConsistencyLevel.QUORUM)).one().getInt(0));
        Counts after = Counts.read();
        assertEquals(50, after.finishedOnLoop - before.finishedOnLoop);
        long speculated = cluster.get(1).callOnInstance(() -> Keyspace.open("ks").getColumnFamilyStore("spec").metric.speculativeRetries.getCount());
        assertTrue("reads that contacted the silent replica must have speculated", speculated > 0);
    }

    @Test
    public void gateKeepsUnsafeShapesOffTheEventLoop()
    {
        Counts before = Counts.read();
        PreparedStatement count = session.prepare("SELECT count(*) FROM ks.tbl WHERE k = ?");
        PreparedStatement in = session.prepare("SELECT v FROM ks.tbl WHERE k IN ?");
        PreparedStatement one = session.prepare("SELECT v FROM ks.tbl WHERE k = ?");
        for (int i = 0; i < 20; i++)
        {
            assertEquals(1L, session.execute(count.bind(i).setConsistencyLevel(ConsistencyLevel.QUORUM)).one().getLong(0));
            assertEquals(i * 100, session.execute(in.bind(Arrays.asList(i)).setConsistencyLevel(ConsistencyLevel.QUORUM)).one().getInt(0));
            assertEquals(i * 100, session.execute(one.bind(i).setConsistencyLevel(ConsistencyLevel.ONE)).one().getInt(0));
        }
        Counts after = Counts.read();
        assertEquals("aggregates and IN must not run inline at QUORUM", 0, after.quorumInline - before.quorumInline);
        assertEquals("CL ONE reads still run inline", 20, after.inline - before.inline);
    }

    private interface Body
    {
        void run() throws Throwable;
    }

    /**
     * Runs {@code body} under JFR and returns blocking events on native-transport event loop threads, except the loop's
     * own non-blocking reads of its client sockets.
     */
    private static List<RecordedEvent> onClientLoops(Body body) throws Throwable
    {
        Path file = Files.createTempFile("quorum-inline", ".jfr");
        try (Recording recording = new Recording())
        {
            for (String event : new String[]{ "jdk.ThreadPark", "jdk.JavaMonitorEnter", "jdk.JavaMonitorWait", "jdk.ThreadSleep", "jdk.FileRead", "jdk.SocketRead" })
                recording.enable(event).withThreshold(java.time.Duration.ZERO).withStackTrace();
            recording.start();
            body.run();
            recording.stop();
            recording.dump(file);

            List<RecordedEvent> blocked = new ArrayList<>();
            for (RecordedEvent event : RecordingFile.readAllEvents(file))
            {
                RecordedThread thread = event.getThread();
                if (thread == null || thread.getJavaName() == null || !thread.getJavaName().startsWith(CLIENT_LOOP_PREFIX))
                    continue;
                if (event.getEventType().getName().equals("jdk.SocketRead") && isNettyNioRead(event))
                    continue;
                blocked.add(event);
            }
            return blocked;
        }
        finally
        {
            Files.deleteIfExists(file);
        }
    }

    private static boolean isNettyNioRead(RecordedEvent event)
    {
        return event.getStackTrace() != null
               && event.getStackTrace().getFrames().stream()
                       .anyMatch(f -> f.getMethod().getType().getName().startsWith("io.netty.channel.nio.AbstractNioByteChannel"));
    }

    /** Node 1's per-request counters, read together. */
    private static final class Counts
    {
        long inline, quorumInline, finishedOnLoop, repaired, loopRejected, resumedOnPool, routedResponses, routerFallbacks;

        static Counts read()
        {
            Counts c = new Counts();
            long[] v = cluster.get(1).callOnInstance(() -> new long[]{
                CqlShardRouter.inlineReadCount(),
                CqlShardRouter.quorumInlineReadCount(),
                StorageProxy.quorumInlineFinishedOnLoopCount(),
                StorageProxy.quorumInlineRepairedCount(),
                StorageProxy.quorumInlineLoopRejectedCount(),
                StorageProxy.inlineReadsResumedCount(),
                ResponseLoopRouter.routedCount(),
                ResponseLoopRouter.fallbackCount()
            });
            c.inline = v[0];
            c.quorumInline = v[1];
            c.finishedOnLoop = v[2];
            c.repaired = v[3];
            c.loopRejected = v[4];
            c.resumedOnPool = v[5];
            c.routedResponses = v[6];
            c.routerFallbacks = v[7];
            return c;
        }
    }
}
