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

import java.util.Arrays;

import com.datastax.driver.core.PreparedStatement;
import com.datastax.driver.core.Row;
import com.datastax.driver.core.Session;
import com.google.common.collect.ImmutableMap;

import org.junit.AfterClass;
import org.junit.BeforeClass;
import org.junit.Test;

import org.apache.cassandra.distributed.Cluster;
import org.apache.cassandra.service.reads.ShardReads;
import org.apache.cassandra.transport.CqlShardRouter;

import static org.apache.cassandra.config.CassandraRelevantProperties.CQL_INGRESS_READ_ROUTING;
import static org.apache.cassandra.config.CassandraRelevantProperties.MUTATION_SHARD_ROUTING;
import static org.apache.cassandra.distributed.api.Feature.GOSSIP;
import static org.apache.cassandra.distributed.api.Feature.NATIVE_PROTOCOL;
import static org.apache.cassandra.distributed.api.Feature.NETWORK;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertNull;
import static org.junit.Assert.assertTrue;

public class CqlIngressReadRoutingTest extends TestBaseImpl
{
    private static final int ROWS = 200;

    @BeforeClass
    public static void setUpClass()
    {
        // Both gates are read once at class-init inside the instance, so they must be set before it starts.
        MUTATION_SHARD_ROUTING.setString("true");
        CQL_INGRESS_READ_ROUTING.setString("true");
    }

    @AfterClass
    public static void tearDownClass()
    {
        CQL_INGRESS_READ_ROUTING.reset();
        MUTATION_SHARD_ROUTING.reset();
    }

    @Test
    public void routesOnlyLocallyServableReadsAndKeepsResultsCorrect() throws Throwable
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
            assertTrue(cluster.get(1).callOnInstance(() -> CqlShardRouter.READS_ENABLED));

            session.execute("CREATE KEYSPACE rf1 WITH replication = {'class':'SimpleStrategy','replication_factor':1}");
            session.execute("CREATE KEYSPACE rf3 WITH replication = {'class':'SimpleStrategy','replication_factor':3}");
            for (String ks : Arrays.asList("rf1", "rf3"))
            {
                session.execute("CREATE TABLE " + ks + ".tbl (k int PRIMARY KEY, v int) WITH memtable = 'trie'");
                PreparedStatement insert = session.prepare("INSERT INTO " + ks + ".tbl (k, v) VALUES (?, ?)");
                for (int i = 0; i < ROWS; i++)
                    session.execute(insert.bind(i, i * 100));
            }

            long routedBefore = readRouted(cluster);
            long inlineBefore = ownerInline(cluster);
            PreparedStatement select = session.prepare("SELECT v FROM rf1.tbl WHERE k = ?");
            for (int i = 0; i < ROWS; i++)
                assertEquals(i * 100, session.execute(select.bind(i)
                                                            .setConsistencyLevel(com.datastax.driver.core.ConsistencyLevel.ONE))
                                             .one().getInt(0));
            assertNull("a missing key reads empty when routed", session.execute(select.bind(ROWS + 1)).one());

            assertTrue("RF=1 CL ONE reads must route at ingress",
                       readRouted(cluster) >= routedBefore + ROWS);
            assertTrue("a routed read's local read must run inline on its owning shard",
                       ownerInline(cluster) >= inlineBefore + ROWS);

            long routedMid = readRouted(cluster);
            PreparedStatement rf3 = session.prepare("SELECT v FROM rf3.tbl WHERE k = ?");
            PreparedStatement in = session.prepare("SELECT v FROM rf1.tbl WHERE k IN ?");
            for (int i = 0; i < ROWS; i++)
            {
                assertEquals(i * 100, session.execute(rf3.bind(i)).one().getInt(0));
                assertEquals(i * 100, session.execute(select.bind(i)
                                                            .setConsistencyLevel(com.datastax.driver.core.ConsistencyLevel.QUORUM))
                                             .one().getInt(0));
                Row row = session.execute(in.bind(Arrays.asList(i))).one();
                assertEquals(i * 100, row.getInt(0));
            }
            assertEquals("RF>1, CL>ONE and IN reads must not route", routedMid, readRouted(cluster));
        }
    }

    private static long readRouted(Cluster cluster)
    {
        return cluster.get(1).callOnInstance(() -> CqlShardRouter.readRoutedCount());
    }

    private static long ownerInline(Cluster cluster)
    {
        return cluster.get(1).callOnInstance(() -> ShardReads.ownerInlineCount());
    }
}
