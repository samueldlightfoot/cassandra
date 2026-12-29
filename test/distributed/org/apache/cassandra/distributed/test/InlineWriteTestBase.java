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
import java.util.Map;
import java.util.concurrent.atomic.AtomicInteger;

import com.datastax.driver.core.ConsistencyLevel;
import com.datastax.driver.core.HostDistance;
import com.datastax.driver.core.PoolingOptions;
import com.datastax.driver.core.PreparedStatement;
import com.datastax.driver.core.ResultSetFuture;
import com.datastax.driver.core.Row;
import com.datastax.driver.core.Session;
import com.datastax.driver.core.policies.RoundRobinPolicy;
import com.datastax.driver.core.policies.WhiteListPolicy;

import org.junit.AfterClass;

import org.apache.cassandra.db.Keyspace;
import org.apache.cassandra.db.WriteWouldBlockException;
import org.apache.cassandra.distributed.Cluster;
import org.apache.cassandra.metrics.StorageMetrics;
import org.apache.cassandra.net.OutboundConnections;
import org.apache.cassandra.net.ReplicaWriteLoopRouter;
import org.apache.cassandra.service.StorageProxy;
import org.apache.cassandra.transport.InlineRequests;
import org.apache.cassandra.utils.FBUtilities;

import static org.apache.cassandra.config.CassandraRelevantProperties.ASYNC_COORDINATOR_READS;
import static org.apache.cassandra.config.CassandraRelevantProperties.CQL_ASYNC_REQUESTS;
import static org.apache.cassandra.config.CassandraRelevantProperties.CQL_INLINE_READS;
import static org.apache.cassandra.config.CassandraRelevantProperties.CQL_INLINE_WRITES;
import static org.apache.cassandra.config.CassandraRelevantProperties.CQL_INTERNODE_LOOP_CONNECTIONS;
import static org.apache.cassandra.config.CassandraRelevantProperties.CQL_INTERNODE_LOOP_REPLIES;
import static org.apache.cassandra.config.CassandraRelevantProperties.CQL_NATIVE_LOOPS;
import static org.apache.cassandra.config.CassandraRelevantProperties.CQL_QUORUM_INLINE_READS;
import static org.apache.cassandra.config.CassandraRelevantProperties.CQL_REPLICA_WRITES_ON_LOOP;
import static org.apache.cassandra.config.CassandraRelevantProperties.CQL_WRITE_RESPONSES_ON_LOOP;
import static org.apache.cassandra.distributed.api.Feature.GOSSIP;
import static org.apache.cassandra.distributed.api.Feature.NATIVE_PROTOCOL;
import static org.apache.cassandra.distributed.api.Feature.NETWORK;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertNotNull;
import static org.junit.Assume.assumeTrue;

/**
 * Client writes coordinated on node 1's native-transport loops, with every loop flag on, over real Netty on the client
 * and internode sides. In-JVM message delivery would skip {@code InboundMessageHandler}, where replicas and the
 * coordinator route writes and acknowledgements onto loops.
 */
public abstract class InlineWriteTestBase extends TestBaseImpl
{
    static final AtomicInteger nextKey = new AtomicInteger();

    static Cluster cluster;
    static com.datastax.driver.core.Cluster driver;
    static Session session;
    static PreparedStatement insert;
    static PreparedStatement select;

    static void startCluster() throws Throwable
    {
        assumeTrue("writes on event loops need a direct I/O commit log (Linux)", FBUtilities.isLinux);
        // Read once at class-init inside each instance, so they must be set before the instances start
        CQL_ASYNC_REQUESTS.setString("true");
        CQL_INLINE_WRITES.setString("true");
        CQL_WRITE_RESPONSES_ON_LOOP.setString("true");
        CQL_REPLICA_WRITES_ON_LOOP.setString("true");
        CQL_INTERNODE_LOOP_CONNECTIONS.setString("true");
        CQL_INTERNODE_LOOP_REPLIES.setString("true");
        CQL_INLINE_READS.setString("true");
        CQL_QUORUM_INLINE_READS.setString("true");
        ASYNC_COORDINATOR_READS.setString("true");
        CQL_NATIVE_LOOPS.setString("4");

        cluster = init(Cluster.build(3)
                              .withInstanceInitializer(ReplicaWriteLoopTestBase.ForcedSyncLag::install)
                              .withConfig(c -> c.with(NATIVE_PROTOCOL, GOSSIP, NETWORK)
                                                .set("dynamic_snitch", false)
                                                .set("commitlog_disk_access_mode", "direct")
                                                .set("hinted_handoff_enabled", true)
                                                .set("memtable", Map.of("configurations",
                                                                        Map.of("default", Map.of("class_name", "TrieMemtable")))))
                              .start());
        // Every request goes to node 1, the coordinator under test, over one connection per loop
        driver = com.datastax.driver.core.Cluster.builder()
                                                 .addContactPoint(cluster.get(1).broadcastAddress().getHostString())
                                                 .withLoadBalancingPolicy(new WhiteListPolicy(new RoundRobinPolicy(),
                                                                                              Collections.singletonList(new InetSocketAddress(cluster.get(1).broadcastAddress().getAddress(), 9042))))
                                                 .withPoolingOptions(new PoolingOptions().setConnectionsPerHost(HostDistance.LOCAL, 4, 4))
                                                 .build();
        session = driver.connect();
        session.execute("CREATE KEYSPACE ks WITH replication = {'class':'SimpleStrategy','replication_factor':3}");
        session.execute("CREATE TABLE ks.tbl (k int PRIMARY KEY, v int) WITH speculative_retry = 'NONE'");
        session.execute("CREATE TABLE ks.counters (k int PRIMARY KEY, c counter)");
        insert = session.prepare("INSERT INTO ks.tbl (k, v) VALUES (?, ?)");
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
            CQL_INLINE_WRITES.reset();
            CQL_WRITE_RESPONSES_ON_LOOP.reset();
            CQL_REPLICA_WRITES_ON_LOOP.reset();
            CQL_INTERNODE_LOOP_CONNECTIONS.reset();
            CQL_INTERNODE_LOOP_REPLIES.reset();
            CQL_INLINE_READS.reset();
            CQL_QUORUM_INLINE_READS.reset();
            ASYNC_COORDINATOR_READS.reset();
            CQL_NATIVE_LOOPS.reset();
        }
    }

    /** Writes {@code count} keys from {@code from} at QUORUM, {@code inFlight} at a time, spreading them over the loops. */
    static void write(int from, int count, int inFlight)
    {
        ResultSetFuture[] window = new ResultSetFuture[inFlight];
        for (int k = from; k < from + count; k++)
        {
            int slot = (k - from) % inFlight;
            if (window[slot] != null)
                window[slot].getUninterruptibly();
            window[slot] = session.executeAsync(insert.bind(k, k * 100).setConsistencyLevel(ConsistencyLevel.QUORUM));
        }
        for (ResultSetFuture future : window)
        {
            if (future != null)
                future.getUninterruptibly();
        }
    }

    static void assertQuorumReads(int from, int count)
    {
        for (int k = from; k < from + count; k++)
        {
            Row row = session.execute(select.bind(k).setConsistencyLevel(ConsistencyLevel.QUORUM)).one();
            assertNotNull("missing key " + k, row);
            assertEquals(k * 100, row.getInt(0));
        }
    }

    /** Write until a whole batch reaches both replicas over loop connections: every loop of node 1 has connected. */
    static void awaitLoopConnections() throws InterruptedException
    {
        for (int pass = 0; pass < 20; pass++)
        {
            int batch = 100;
            long routed = replicasRouted();
            write(nextKey.getAndAdd(batch), batch, 8);
            if (replicasRouted() - routed == 2 * batch)
                return;
            // A failed connect waits a second before the next try
            Thread.sleep(1100);
        }
        throw new AssertionError("loop connections never all established");
    }

    /** Writes from loop connections that nodes 2 and 3 applied on their arrival loops. */
    static long replicasRouted()
    {
        long routed = 0;
        for (int node = 2; node <= 3; node++)
            routed += cluster.get(node).callOnInstance(() -> ReplicaWriteLoopRouter.routedCount());
        return routed;
    }

    /** Applies to ks.tbl on {@code node}. */
    static long applied(int node)
    {
        return cluster.get(node).callOnInstance(() -> Keyspace.open("ks").getColumnFamilyStore("tbl").metric.writeLatency.latency.getCount());
    }

    /** Node 1's coordinator counters, read together. */
    static final class Coordinator
    {
        long inlineWrites, fallbacks, localGiveUps, completedOnLoop, loopSends, hints, continuations, quorumInlineReads;

        static Coordinator read()
        {
            Coordinator c = new Coordinator();
            long[] v = cluster.get(1).callOnInstance(() -> {
                long continuations = 0;
                for (WriteWouldBlockException.Reason reason : WriteWouldBlockException.Reason.values())
                    continuations += WriteWouldBlockException.continuationCount(reason);
                return new long[]{
                    InlineRequests.inlineWriteCount(),
                    InlineRequests.inlineWriteFallbackCount(),
                    InlineRequests.inlineWriteLocalGiveUpCount(),
                    StorageProxy.writesCompletedOnLoopCount(),
                    OutboundConnections.loopSendCount(),
                    StorageMetrics.totalHints.getCount(),
                    continuations,
                    InlineRequests.quorumInlineReadCount()
                };
            });
            c.inlineWrites = v[0];
            c.fallbacks = v[1];
            c.localGiveUps = v[2];
            c.completedOnLoop = v[3];
            c.loopSends = v[4];
            c.hints = v[5];
            c.continuations = v[6];
            c.quorumInlineReads = v[7];
            return c;
        }
    }
}
