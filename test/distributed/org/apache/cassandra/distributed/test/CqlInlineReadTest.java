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
import java.util.concurrent.atomic.AtomicInteger;

import com.datastax.driver.core.PreparedStatement;
import com.datastax.driver.core.Row;
import com.datastax.driver.core.Session;
import com.datastax.driver.core.policies.RoundRobinPolicy;
import com.datastax.driver.core.policies.WhiteListPolicy;
import com.google.common.collect.ImmutableMap;

import org.junit.AfterClass;
import org.junit.BeforeClass;
import org.junit.Test;

import org.apache.cassandra.distributed.Cluster;
import org.apache.cassandra.net.Verb;
import org.apache.cassandra.service.reads.InlineReads;
import org.apache.cassandra.transport.InlineRequests;

import static org.apache.cassandra.config.CassandraRelevantProperties.CQL_ASYNC_REQUESTS;
import static org.apache.cassandra.config.CassandraRelevantProperties.CQL_INLINE_READS;
import static org.apache.cassandra.distributed.api.Feature.GOSSIP;
import static org.apache.cassandra.distributed.api.Feature.NATIVE_PROTOCOL;
import static org.apache.cassandra.distributed.api.Feature.NETWORK;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertNull;
import static org.junit.Assert.assertTrue;

public class CqlInlineReadTest extends TestBaseImpl
{
    private static final int ROWS = 200;

    @BeforeClass
    public static void setUpClass()
    {
        // Read once at class-init inside the instance, so it must be set before the instance starts.
        CQL_ASYNC_REQUESTS.setString("true");
        CQL_INLINE_READS.setString("true");
    }

    @AfterClass
    public static void tearDownClass()
    {
        CQL_ASYNC_REQUESTS.reset();
        CQL_INLINE_READS.reset();
    }

    @Test
    public void inlinesOnlyLocallyServableReadsAndKeepsResultsCorrect() throws Throwable
    {
        try (Cluster cluster = init(Cluster.build(1)
                                           .withConfig(c -> c.with(NATIVE_PROTOCOL, GOSSIP, NETWORK)
                                                             .set("memtable", ImmutableMap.of(
                                                                 "configurations", ImmutableMap.of(
                                                                     "trie", ImmutableMap.of("class_name", "TrieMemtable")))))
                                           .start());
             com.datastax.driver.core.Cluster driver = com.datastax.driver.core.Cluster.builder()
                                                                                         .addContactPoint(cluster.get(1).broadcastAddress().getHostString())
                                                                                         .build();
             Session session = driver.connect())
        {
            assertTrue(cluster.get(1).callOnInstance(() -> InlineRequests.INLINE_READS));

            session.execute("CREATE KEYSPACE rf1 WITH replication = {'class':'SimpleStrategy','replication_factor':1}");
            session.execute("CREATE KEYSPACE rf3 WITH replication = {'class':'SimpleStrategy','replication_factor':3}");
            for (String ks : Arrays.asList("rf1", "rf3"))
            {
                session.execute("CREATE TABLE " + ks + ".tbl (k int PRIMARY KEY, v int) WITH memtable = 'trie'");
                PreparedStatement insert = session.prepare("INSERT INTO " + ks + ".tbl (k, v) VALUES (?, ?)");
                for (int i = 0; i < ROWS; i++)
                    session.execute(insert.bind(i, i * 100));
            }

            long inlinedBefore = inlined(cluster);
            long localInlineBefore = ownerInline(cluster);
            PreparedStatement select = session.prepare("SELECT v FROM rf1.tbl WHERE k = ?");
            for (int i = 0; i < ROWS; i++)
                assertEquals(i * 100, session.execute(select.bind(i)
                                                            .setConsistencyLevel(com.datastax.driver.core.ConsistencyLevel.ONE))
                                             .one().getInt(0));
            assertNull("a missing key reads empty when inlined", session.execute(select.bind(ROWS + 1)).one());

            assertTrue("RF=1 CL ONE reads must run inline on the event loop",
                       inlined(cluster) >= inlinedBefore + ROWS);
            assertTrue("an inline read's local read must run inline too",
                       ownerInline(cluster) >= localInlineBefore + ROWS);

            long inlinedRf3 = inlined(cluster);
            PreparedStatement rf3 = session.prepare("SELECT v FROM rf3.tbl WHERE k = ?");
            for (int i = 0; i < ROWS; i++)
                assertEquals(i * 100, session.execute(rf3.bind(i)).one().getInt(0));
            assertTrue("a node holding a full replica inlines at any RF",
                       inlined(cluster) >= inlinedRf3 + ROWS);

            long inlinedMid = inlined(cluster);
            PreparedStatement in = session.prepare("SELECT v FROM rf1.tbl WHERE k IN ?");
            for (int i = 0; i < ROWS; i++)
            {
                assertEquals(i * 100, session.execute(select.bind(i)
                                                            .setConsistencyLevel(com.datastax.driver.core.ConsistencyLevel.QUORUM))
                                             .one().getInt(0));
                Row row = session.execute(in.bind(Arrays.asList(i))).one();
                assertEquals(i * 100, row.getInt(0));
            }
            assertEquals("CL>ONE and IN reads must not run inline", inlinedMid, inlined(cluster));
        }
    }

    @Test
    public void inlineReadsAtRf3ReadOnlyTheLocalReplica() throws Throwable
    {
        try (Cluster cluster = init(Cluster.build(3)
                                           .withConfig(c -> c.with(NATIVE_PROTOCOL, GOSSIP, NETWORK))
                                           .start());
             com.datastax.driver.core.Cluster driver = com.datastax.driver.core.Cluster.builder()
                                                                                         .addContactPoint(cluster.get(1).broadcastAddress().getHostString())
                                                                                         .withLoadBalancingPolicy(new WhiteListPolicy(new RoundRobinPolicy(),
                                                                                                                                      Collections.singletonList(new InetSocketAddress(cluster.get(1).broadcastAddress().getAddress(), 9042))))
                                                                                         .build();
             Session session = driver.connect())
        {
            session.execute("CREATE KEYSPACE ks3 WITH replication = {'class':'SimpleStrategy','replication_factor':3}");
            // ALWAYS would normally send a second data request up front; an inline read must not.
            session.execute("CREATE TABLE ks3.tbl (k int PRIMARY KEY, v int) WITH speculative_retry = 'ALWAYS'");
            PreparedStatement insert = session.prepare("INSERT INTO ks3.tbl (k, v) VALUES (?, ?)");
            for (int i = 0; i < ROWS; i++)
                session.execute(insert.bind(i, i * 100).setConsistencyLevel(com.datastax.driver.core.ConsistencyLevel.ALL));

            AtomicInteger readsSent = new AtomicInteger();
            cluster.filters().verbs(Verb.READ_REQ.id).from(1).messagesMatching((from, to, msg) -> {
                readsSent.incrementAndGet();
                return false;
            }).drop();

            long inlinedBefore = inlined(cluster);
            PreparedStatement select = session.prepare("SELECT v FROM ks3.tbl WHERE k = ?");
            for (int i = 0; i < ROWS; i++)
                assertEquals(i * 100, session.execute(select.bind(i)
                                                            .setConsistencyLevel(com.datastax.driver.core.ConsistencyLevel.ONE))
                                             .one().getInt(0));
            assertTrue("RF=3 CL ONE reads on a replica must run inline", inlined(cluster) >= inlinedBefore + ROWS);
            assertEquals("an inline read must not contact another replica", 0, readsSent.get());
            assertEquals(0L, (long) cluster.get(1).callOnInstance(() -> InlineReads.inlineNotLocalCount()));

            long inlinedMid = inlined(cluster);
            for (int i = 0; i < ROWS; i++)
                assertEquals(i * 100, session.execute(select.bind(i)
                                                            .setConsistencyLevel(com.datastax.driver.core.ConsistencyLevel.QUORUM))
                                             .one().getInt(0));
            assertEquals("QUORUM reads must not run inline", inlinedMid, inlined(cluster));
            assertTrue("QUORUM reads must contact other replicas", readsSent.get() > 0);
        }
    }

    private static long inlined(Cluster cluster)
    {
        return cluster.get(1).callOnInstance(() -> InlineRequests.inlineReadCount());
    }

    private static long ownerInline(Cluster cluster)
    {
        return cluster.get(1).callOnInstance(() -> InlineReads.ownerInlineCount());
    }
}
