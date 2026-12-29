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
import java.util.Arrays;
import java.util.Collections;
import java.util.List;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.Consumer;

import com.datastax.driver.core.ConsistencyLevel;
import com.datastax.driver.core.PreparedStatement;
import com.datastax.driver.core.QueryTrace;
import com.datastax.driver.core.ResultSet;
import com.datastax.driver.core.Row;
import com.datastax.driver.core.Session;
import com.datastax.driver.core.SimpleStatement;
import com.datastax.driver.core.exceptions.ReadTimeoutException;
import com.datastax.driver.core.policies.RoundRobinPolicy;
import com.datastax.driver.core.policies.WhiteListPolicy;

import org.junit.AfterClass;
import org.junit.BeforeClass;
import org.junit.Test;

import org.apache.cassandra.db.Keyspace;
import org.apache.cassandra.distributed.Cluster;
import org.apache.cassandra.distributed.api.IInstanceConfig;
import org.apache.cassandra.distributed.api.IIsolatedExecutor.SerializableCallable;
import org.apache.cassandra.metrics.ClientRequestsMetricsHolder;
import org.apache.cassandra.net.Verb;
import org.apache.cassandra.service.StorageProxy;
import org.apache.cassandra.transport.InlineRequests;

import static org.apache.cassandra.config.CassandraRelevantProperties.ASYNC_COORDINATOR_READS;
import static org.apache.cassandra.config.CassandraRelevantProperties.CQL_ASYNC_REQUESTS;
import static org.apache.cassandra.config.CassandraRelevantProperties.CQL_INLINE_READS;
import static org.apache.cassandra.config.CassandraRelevantProperties.READS_THRESHOLDS_COORDINATOR_DEFENSIVE_CHECKS_ENABLED;
import static org.apache.cassandra.distributed.api.Feature.GOSSIP;
import static org.apache.cassandra.distributed.api.Feature.NATIVE_PROTOCOL;
import static org.apache.cassandra.distributed.api.Feature.NETWORK;
import static org.apache.cassandra.distributed.shared.AssertUtils.assertRows;
import static org.apache.cassandra.distributed.shared.AssertUtils.row;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertNull;
import static org.junit.Assert.assertTrue;
import static org.junit.Assert.fail;

public class AsyncCoordinatorReadTest extends TestBaseImpl
{
    private static final int KEYS = 50;
    private static final int CLUSTERINGS = 25;
    private static final List<ConsistencyLevel> LEVELS = Arrays.asList(ConsistencyLevel.ONE, ConsistencyLevel.QUORUM, ConsistencyLevel.ALL);

    @BeforeClass
    public static void setUpClass()
    {
        // Read once at class-init inside the instance, so it must be set before the instance starts.
        CQL_ASYNC_REQUESTS.setString("true");
        ASYNC_COORDINATOR_READS.setString("true");
        // Fails a request whose coordinator warnings are touched on a thread that does not hold them
        READS_THRESHOLDS_COORDINATOR_DEFENSIVE_CHECKS_ENABLED.setBoolean(true);
    }

    @AfterClass
    public static void tearDownClass()
    {
        CQL_ASYNC_REQUESTS.reset();
        ASYNC_COORDINATOR_READS.reset();
        READS_THRESHOLDS_COORDINATOR_DEFENSIVE_CHECKS_ENABLED.reset();
    }

    @Test
    public void readsAreCorrectAtEveryConsistencyLevel() throws Throwable
    {
        try (Cluster cluster = cluster(); com.datastax.driver.core.Cluster driver = driver(cluster); Session session = driver.connect())
        {
            populate(session, "speculative_retry = '99p'");

            long resumedBefore = resumed(cluster);
            PreparedStatement byKey = session.prepare("SELECT c, v FROM ks.tbl WHERE k = ?");
            PreparedStatement byRow = session.prepare("SELECT v FROM ks.tbl WHERE k = ? AND c = ?");
            PreparedStatement limited = session.prepare("SELECT c FROM ks.tbl WHERE k = ? LIMIT 3");
            PreparedStatement in = session.prepare("SELECT k, v FROM ks.tbl WHERE k IN ? AND c = 0");
            for (ConsistencyLevel cl : LEVELS)
            {
                for (int k = 0; k < KEYS; k++)
                {
                    assertEquals(cl + " k=" + k, value(k, 7), session.execute(byRow.bind(k, 7).setConsistencyLevel(cl)).one().getInt(0));

                    // A page smaller than the partition: every page is a separate read, resumed from the paging state
                    List<Row> rows = session.execute(byKey.bind(k).setConsistencyLevel(cl).setFetchSize(10)).all();
                    assertEquals(cl + " k=" + k, CLUSTERINGS, rows.size());
                    for (int c = 0; c < CLUSTERINGS; c++)
                    {
                        assertEquals(c, rows.get(c).getInt(0));
                        assertEquals(value(k, c), rows.get(c).getInt(1));
                    }

                    assertEquals(3, session.execute(limited.bind(k).setConsistencyLevel(cl)).all().size());
                }
                List<Row> rows = session.execute(in.bind(Arrays.asList(1, 2, 3)).setConsistencyLevel(cl)).all();
                assertEquals(3, rows.size());
                for (Row row : rows)
                    assertEquals(value(row.getInt(0), 0), row.getInt(1));

                Row row = session.execute(new SimpleStatement("SELECT v FROM ks.tbl WHERE k = 4 AND c = 5").setConsistencyLevel(cl)).one();
                assertEquals(value(4, 5), row.getInt(0));
                assertNull("a missing key reads empty", session.execute(byRow.bind(KEYS + 1, 0).setConsistencyLevel(cl)).one());
            }
            assertTrue("reads waiting on other replicas must resume asynchronously", resumed(cluster) > resumedBefore);
        }
    }

    @Test
    public void digestMismatchRepairsTheStaleReplica() throws Throwable
    {
        try (Cluster cluster = cluster(); com.datastax.driver.core.Cluster driver = driver(cluster); Session session = driver.connect())
        {
            populate(session, "read_repair = 'BLOCKING'");
            // Node 2 alone has a newer value, so an ALL read sees a digest mismatch
            cluster.get(2).executeInternal("INSERT INTO ks.tbl (k, c, v) VALUES (1, 1, -1) USING TIMESTAMP ?", Long.MAX_VALUE / 2);

            long resumedBefore = resumed(cluster);
            Row row = session.execute(new SimpleStatement("SELECT v FROM ks.tbl WHERE k = 1 AND c = 1").setConsistencyLevel(ConsistencyLevel.ALL)).one();
            assertEquals(-1, row.getInt(0));
            assertTrue(resumed(cluster) > resumedBefore);

            for (int node = 1; node <= 3; node++)
                assertRows(cluster.get(node).executeInternal("SELECT v FROM ks.tbl WHERE k = 1 AND c = 1"), row(-1));
        }
    }

    @Test
    public void unansweredReadTimesOut() throws Throwable
    {
        try (Cluster cluster = cluster(); com.datastax.driver.core.Cluster driver = driver(cluster); Session session = driver.connect())
        {
            populate(session, "speculative_retry = 'NONE'");
            cluster.filters().verbs(Verb.READ_REQ.id).from(1).drop();

            PreparedStatement byRow = session.prepare("SELECT v FROM ks.tbl WHERE k = ? AND c = ?");
            long timeoutsBefore = cluster.get(1).callOnInstance(() -> ClientRequestsMetricsHolder.readMetrics.timeouts.getCount());
            long started = System.nanoTime();
            try
            {
                session.execute(byRow.bind(1, 1).setConsistencyLevel(ConsistencyLevel.QUORUM));
                fail("a QUORUM read with no remote replica answering must time out");
            }
            catch (ReadTimeoutException e)
            {
                assertTrue(e.getReceivedAcknowledgements() < e.getRequiredAcknowledgements());
            }
            long elapsedMillis = (System.nanoTime() - started) / 1_000_000;
            assertTrue("timed out after " + elapsedMillis + "ms", elapsedMillis >= 900 && elapsedMillis < 5000);
            assertEquals(timeoutsBefore + 1, (long) cluster.get(1).callOnInstance(() -> ClientRequestsMetricsHolder.readMetrics.timeouts.getCount()));

            cluster.filters().reset();
            assertEquals(value(1, 1), session.execute(byRow.bind(1, 1).setConsistencyLevel(ConsistencyLevel.QUORUM)).one().getInt(0));
        }
    }

    @Test
    public void slowReplicaIsSpeculatedAround() throws Throwable
    {
        try (Cluster cluster = cluster(); com.datastax.driver.core.Cluster driver = driver(cluster); Session session = driver.connect())
        {
            populate(session, "speculative_retry = '50ms'");
            // Node 2 never answers: a QUORUM read that picked it can only succeed by speculating to node 3
            AtomicInteger dropped = new AtomicInteger();
            cluster.filters().verbs(Verb.READ_REQ.id).from(1).to(2).messagesMatching((from, to, msg) -> {
                dropped.incrementAndGet();
                return true;
            }).drop();

            SerializableCallable<Long> speculated = () -> Keyspace.open("ks").getColumnFamilyStore("tbl").metric.speculativeRetries.getCount();
            long before = cluster.get(1).callOnInstance(speculated);
            PreparedStatement byRow = session.prepare("SELECT v FROM ks.tbl WHERE k = ? AND c = ?");
            for (int k = 0; k < KEYS; k++)
                assertEquals(value(k, 2), session.execute(byRow.bind(k, 2).setConsistencyLevel(ConsistencyLevel.QUORUM)).one().getInt(0));
            assertTrue("reads must have been sent to the silent replica", dropped.get() > 0);
            assertTrue(cluster.get(1).callOnInstance(speculated) >= before + dropped.get());
        }
    }

    @Test
    public void warningsAndTracingReachTheClient() throws Throwable
    {
        try (Cluster cluster = cluster(c -> c.set("read_thresholds_enabled", true).set("tombstone_warn_threshold", 5));
             com.datastax.driver.core.Cluster driver = driver(cluster);
             Session session = driver.connect())
        {
            populate(session, "read_repair = 'BLOCKING'");
            PreparedStatement delete = session.prepare("DELETE FROM ks.tbl WHERE k = ? AND c = ?");
            for (int k = 1; k <= 3; k++)
                for (int c = 0; c < 10; c++)
                    session.execute(delete.bind(k, c).setConsistencyLevel(ConsistencyLevel.ALL));

            long resumedBefore = resumed(cluster);
            String cql = "SELECT * FROM ks.tbl WHERE k IN (1, 2, 3)";
            // Unpaged: a paged IN reads one partition at a time, synchronously
            ResultSet rs = session.execute(new SimpleStatement(cql).setConsistencyLevel(ConsistencyLevel.QUORUM).setFetchSize(Integer.MAX_VALUE));
            assertEquals(3 * (CLUSTERINGS - 10), rs.all().size());
            List<String> warnings = rs.getExecutionInfo().getWarnings();
            assertEquals(warnings.toString(), 3, warnings.size());
            for (String warning : warnings)
                assertTrue(warning, warning.contains("tombstone warnings for query"));
            assertTrue(resumed(cluster) > resumedBefore);

            cluster.get(2).executeInternal("INSERT INTO ks.tbl (k, c, v) VALUES (4, 4, -1) USING TIMESTAMP ?", Long.MAX_VALUE / 2);
            rs = session.execute(new SimpleStatement("SELECT v FROM ks.tbl WHERE k = 4 AND c = 4").setConsistencyLevel(ConsistencyLevel.ALL).enableTracing());
            assertEquals(-1, rs.one().getInt(0));
            boolean traced = false;
            for (QueryTrace.Event event : rs.getExecutionInfo().getQueryTrace().getEvents())
                traced |= event.getDescription().startsWith("Digest mismatch");
            assertTrue("the digest mismatch must be traced from the resumed read", traced);
        }
    }

    @Test
    public void inlineReadsStayOnTheEventLoop() throws Throwable
    {
        CQL_INLINE_READS.setString("true");
        try (Cluster cluster = cluster(); com.datastax.driver.core.Cluster driver = driver(cluster); Session session = driver.connect())
        {
            assertTrue(cluster.get(1).callOnInstance(() -> InlineRequests.INLINE_READS));
            populate(session, "speculative_retry = '99p'");

            long inlinedBefore = cluster.get(1).callOnInstance(() -> InlineRequests.inlineReadCount());
            long immediateBefore = cluster.get(1).callOnInstance(() -> StorageProxy.asyncReadsImmediateCount());
            long resumedBefore = resumed(cluster);
            PreparedStatement byKey = session.prepare("SELECT c, v FROM ks.tbl WHERE k = ?");
            for (int k = 0; k < KEYS; k++)
                assertEquals(CLUSTERINGS, session.execute(byKey.bind(k).setConsistencyLevel(ConsistencyLevel.ONE)).all().size());

            assertTrue(cluster.get(1).callOnInstance(() -> InlineRequests.inlineReadCount()) >= inlinedBefore + KEYS);
            assertTrue("an inline read has its only response by the time it is sent",
                       cluster.get(1).callOnInstance(() -> StorageProxy.asyncReadsImmediateCount()) >= immediateBefore + KEYS);
            assertEquals(resumedBefore, resumed(cluster));
            assertEquals(0L, (long) cluster.get(1).callOnInstance(() -> StorageProxy.inlineReadsResumedCount()));
        }
        finally
        {
            CQL_INLINE_READS.reset();
        }
    }

    private static Cluster cluster() throws Throwable
    {
        return cluster(c -> {});
    }

    private static Cluster cluster(Consumer<IInstanceConfig> config) throws Throwable
    {
        return init(Cluster.build(3)
                           .withConfig(c -> {
                               c.with(NATIVE_PROTOCOL, GOSSIP, NETWORK)
                                .set("read_request_timeout", "1000ms");
                               config.accept(c);
                           })
                           .start());
    }

    /** Coordinates every request on node 1. */
    private static com.datastax.driver.core.Cluster driver(Cluster cluster)
    {
        InetSocketAddress node1 = new InetSocketAddress(cluster.get(1).broadcastAddress().getAddress(), 9042);
        return com.datastax.driver.core.Cluster.builder()
                                               .addContactPoint(cluster.get(1).broadcastAddress().getHostString())
                                               .withLoadBalancingPolicy(new WhiteListPolicy(new RoundRobinPolicy(), Collections.singletonList(node1)))
                                               .build();
    }

    private static void populate(Session session, String tableOptions)
    {
        session.execute("CREATE KEYSPACE IF NOT EXISTS ks WITH replication = {'class':'SimpleStrategy','replication_factor':3}");
        session.execute("CREATE TABLE ks.tbl (k int, c int, v int, PRIMARY KEY (k, c)) WITH " + tableOptions);
        PreparedStatement insert = session.prepare("INSERT INTO ks.tbl (k, c, v) VALUES (?, ?, ?)");
        for (int k = 0; k < KEYS; k++)
            for (int c = 0; c < CLUSTERINGS; c++)
                session.execute(insert.bind(k, c, value(k, c)).setConsistencyLevel(ConsistencyLevel.ALL));
    }

    private static int value(int k, int c)
    {
        return k * 1000 + c;
    }

    private static long resumed(Cluster cluster)
    {
        return cluster.get(1).callOnInstance(() -> StorageProxy.asyncReadsResumedCount());
    }
}
