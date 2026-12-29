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
import java.util.HashMap;
import java.util.List;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;

import com.datastax.driver.core.ConsistencyLevel;
import com.datastax.driver.core.PreparedStatement;
import com.datastax.driver.core.Session;
import com.datastax.driver.core.policies.RoundRobinPolicy;
import com.datastax.driver.core.policies.WhiteListPolicy;

import org.junit.FixMethodOrder;
import org.junit.Test;
import org.junit.runners.MethodSorters;

import org.apache.cassandra.distributed.Cluster;
import org.apache.cassandra.net.OutboundConnections;
import org.apache.cassandra.net.ReplicaReadLoopRouter;
import org.apache.cassandra.net.ResponseLoopRouter;
import org.apache.cassandra.transport.TlsTestUtils;

import jdk.jfr.consumer.RecordedEvent;

import static org.apache.cassandra.config.CassandraRelevantProperties.ASYNC_COORDINATOR_READS;
import static org.apache.cassandra.config.CassandraRelevantProperties.CQL_ASYNC_REQUESTS;
import static org.apache.cassandra.config.CassandraRelevantProperties.CQL_INLINE_READS;
import static org.apache.cassandra.config.CassandraRelevantProperties.CQL_INTERNODE_LOOP_CONNECTIONS;
import static org.apache.cassandra.config.CassandraRelevantProperties.CQL_INTERNODE_LOOP_REPLIES;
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
 * Native-transport loops owning their internode connections, over real Netty with internode TLS. The coordinator's
 * loop i sends READ_REQ on its own connection; the replica reads it on its loop i, runs the read there and replies
 * either on its own loop-i connection or, with replies on, back on the connection the request arrived on. Either way
 * the reply arrives on the coordinator's loop i: no hand-off between threads.
 */
// The restart flushes node 3's data to sstables its loops would give up reading uncached, so it runs last
@FixMethodOrder(MethodSorters.NAME_ASCENDING)
public abstract class InternodeLoopConnectionTestBase extends TestBaseImpl
{
    private static final int READS = 200;

    private static boolean replies;
    private static Cluster cluster;
    private static com.datastax.driver.core.Cluster driver;
    private static Session session;
    private static PreparedStatement select;

    static void startCluster(boolean withReplies) throws Throwable
    {
        replies = withReplies;
        // Read once at class-init inside each instance, so they must be set before the instances start
        CQL_ASYNC_REQUESTS.setString("true");
        CQL_INLINE_READS.setString("true");
        ASYNC_COORDINATOR_READS.setString("true");
        CQL_QUORUM_INLINE_READS.setString("true");
        CQL_REPLICA_READS_ON_LOOP.setString("true");
        SUSPENDABLE_READS.setString("true");
        CQL_INTERNODE_LOOP_CONNECTIONS.setString("true");
        CQL_INTERNODE_LOOP_REPLIES.setString(Boolean.toString(withReplies));
        CQL_NATIVE_LOOPS.setString("4");

        cluster = init(Cluster.build(3)
                              .withConfig(c -> c.with(NATIVE_PROTOCOL, GOSSIP, NETWORK)
                                                .set("dynamic_snitch", false)
                                                .set("disk_access_mode", "standard")
                                                .set("server_encryption_options", encryption()))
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

    static void stopCluster() throws Exception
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
            CQL_INTERNODE_LOOP_REPLIES.reset();
            CQL_NATIVE_LOOPS.reset();
        }
    }

    private static HashMap<String, Object> encryption()
    {
        HashMap<String, Object> encryption = new HashMap<>();
        encryption.put("optional", "false");
        encryption.put("internode_encryption", "all");
        encryption.put("keystore", TlsTestUtils.SERVER_KEYSTORE_PATH);
        encryption.put("keystore_password", TlsTestUtils.SERVER_KEYSTORE_PASSWORD);
        encryption.put("truststore", TlsTestUtils.SERVER_TRUSTSTORE_PATH);
        encryption.put("truststore_password", TlsTestUtils.SERVER_TRUSTSTORE_PASSWORD);
        return encryption;
    }

    @Test
    public void aReadCrossesNoThreads() throws Throwable
    {
        awaitLoopConnections();

        long[] before = counts();
        List<RecordedEvent> blocked = EventLoopBlockingDetector.onClientLoops(this::readAll);
        long[] after = counts();
        long sends = after[0] - before[0], fallbacks = after[1] - before[1], steerMisses = after[2] - before[2];
        long responses = after[3] - before[3], onOwnLoop = after[4] - before[4];
        long replicaReads = after[5] - before[5], onArrivalLoop = after[6] - before[6];
        long flushes = after[7] - before[7], flushedMessages = after[8] - before[8], repliesBack = after[9] - before[9];

        String all = String.format("sends %d, replies back %d, fallbacks %d, steer misses %d, responses %d (own loop %d), replica reads %d (arrival loop %d)",
                                   sends, repliesBack, fallbacks, steerMisses, responses, onOwnLoop, replicaReads, onArrivalLoop);
        if (replies)
        {
            assertTrue("each read sends its request on a loop connection: " + all, sends >= READS);
            assertTrue("each reply goes back on its request's connection: " + all, repliesBack >= READS);
        }
        else
        {
            assertTrue("each read sends a request and a reply on loop connections: " + all, sends >= 2 * READS);
            assertEquals("no reply goes back on a request's connection: " + all, 0, repliesBack);
        }
        assertEquals("established loop connections are always used", 0, fallbacks);
        assertEquals(0, steerMisses);
        assertTrue("replies reach the coordinator's loops: " + responses, responses >= READS);
        assertEquals("every reply arrives on the loop that sent its request", responses, onOwnLoop);
        assertTrue("replica reads run on the loops: " + replicaReads, replicaReads >= READS);
        assertEquals("every replica read runs on the loop it arrived on", replicaReads, onArrivalLoop);
        assertEquals("every message sent on a loop connection is flushed and counted", sends + repliesBack, flushedMessages);
        assertTrue("flushes: " + flushes, flushes > 0 && flushes <= flushedMessages);
        assertEquals("an event loop blocked: " + blocked, 0, blocked.size());
    }

    @Test
    public void readsNeverFailWhileAPeerRestarts() throws Throwable
    {
        awaitLoopConnections();
        cluster.get(3).shutdown().get();

        // Node 3 accepts on its storage port before its loop port opens: reads must use the shared connections meanwhile
        AtomicBoolean stop = new AtomicBoolean();
        AtomicInteger reads = new AtomicInteger(), failures = new AtomicInteger();
        AtomicReference<Throwable> firstFailure = new AtomicReference<>();
        Thread reader = new Thread(() -> {
            while (!stop.get())
            {
                int k = reads.getAndIncrement() % READS;
                try
                {
                    assertEquals(k * 100, session.execute(select.bind(k).setConsistencyLevel(ConsistencyLevel.QUORUM)).one().getInt(0));
                }
                catch (Throwable t)
                {
                    failures.incrementAndGet();
                    firstFailure.compareAndSet(null, t);
                }
            }
        });
        reader.start();
        try
        {
            cluster.get(3).startup();
            // The restarted peer's loops connect again and are used again
            awaitLoopConnections();
        }
        finally
        {
            stop.set(true);
            reader.join();
        }
        assertEquals("reads failed while the peer restarted, first: " + firstFailure.get(), 0, failures.get());
        assertTrue(reads.get() > READS);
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
            long fallbacks = counts()[1];
            readAll();
            if (counts()[1] == fallbacks)
                return;
            // A failed connect waits a second before the next try
            Thread.sleep(1100);
        }
        throw new AssertionError("loop connections never all established");
    }

    /**
     * Summed over the nodes: loop-connection sends, fallbacks and steer misses; routed responses and those on their own
     * loop; replica reads on the loops and those on their arrival loop; loop-connection flushes and messages flushed;
     * replies sent back on their request's connection.
     */
    private static long[] counts()
    {
        long[] sum = new long[10];
        for (int node = 1; node <= 3; node++)
        {
            long[] v = cluster.get(node).callOnInstance(() -> new long[]{
                OutboundConnections.loopSendCount(),
                OutboundConnections.loopFallbackCount(),
                OutboundConnections.loopSteerMissCount(),
                ResponseLoopRouter.routedCount(),
                ResponseLoopRouter.ownLoopCount(),
                ReplicaReadLoopRouter.routedCount(),
                ReplicaReadLoopRouter.arrivalLoopCount(),
                OutboundConnections.flushCounts()[0],
                OutboundConnections.flushCounts()[1],
                OutboundConnections.loopReplyCount()
            });
            for (int i = 0; i < sum.length; i++)
                sum[i] += v[i];
        }
        return sum;
    }
}
