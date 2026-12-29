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
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.NavigableMap;
import java.util.Random;
import java.util.TreeMap;

import com.datastax.driver.core.ConsistencyLevel;
import com.datastax.driver.core.PreparedStatement;
import com.datastax.driver.core.Row;
import com.datastax.driver.core.Session;
import com.datastax.driver.core.Statement;
import com.datastax.driver.core.policies.RoundRobinPolicy;
import com.datastax.driver.core.policies.WhiteListPolicy;

import org.junit.After;
import org.junit.Before;
import org.junit.Test;

import org.apache.cassandra.cache.ChunkCache;
import org.apache.cassandra.db.Keyspace;
import org.apache.cassandra.distributed.Cluster;
import org.apache.cassandra.io.sstable.format.SSTableReader;
import org.apache.cassandra.io.util.ReadWouldBlockException;
import org.apache.cassandra.service.StorageProxy;
import org.apache.cassandra.utils.memory.BufferPools;

import static org.apache.cassandra.config.CassandraRelevantProperties.ASYNC_COORDINATOR_READS;
import static org.apache.cassandra.config.CassandraRelevantProperties.CQL_ASYNC_REQUESTS;
import static org.apache.cassandra.config.CassandraRelevantProperties.CQL_INLINE_READS;
import static org.apache.cassandra.config.CassandraRelevantProperties.SUSPENDABLE_READS;
import static org.apache.cassandra.config.CassandraRelevantProperties.SUSPENDABLE_READS_MIN_HIT_PERCENT;
import static org.apache.cassandra.distributed.api.Feature.GOSSIP;
import static org.apache.cassandra.distributed.api.Feature.NATIVE_PROTOCOL;
import static org.apache.cassandra.distributed.api.Feature.NETWORK;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertTrue;

/**
 * Inline reads that give up on storage at random points (partially cached partitions of random shape: wide and
 * narrow, static columns, collections, row and range tombstones, several sstables plus a memtable, compressed and
 * not) must return exactly what a model of the writes says, never mark an sstable suspect, and return every
 * chunk-cache buffer. Seed: -Dsuspendable.fuzz.seed.
 */
public class SuspendableLocalReadFuzzTest extends TestBaseImpl
{
    private static final int PARTITIONS = 25;
    private static final String[] TABLES = { "plain", "lz4" };

    @Before
    public void flags()
    {
        CQL_ASYNC_REQUESTS.setString("true");
        CQL_INLINE_READS.setString("true");
        ASYNC_COORDINATOR_READS.setString("true");
        SUSPENDABLE_READS.setString("true");
        SUSPENDABLE_READS_MIN_HIT_PERCENT.setInt(0); // attempt every read, however many give up
    }

    @After
    public void resetFlags()
    {
        CQL_ASYNC_REQUESTS.reset();
        CQL_INLINE_READS.reset();
        ASYNC_COORDINATOR_READS.reset();
        SUSPENDABLE_READS.reset();
        SUSPENDABLE_READS_MIN_HIT_PERCENT.reset();
    }

    @Test
    public void bti() throws Throwable
    {
        fuzz("bti");
    }

    @Test
    public void big() throws Throwable
    {
        fuzz("big");
    }

    /** What the writes say a partition holds: its static value and its live rows. */
    private static final class Partition
    {
        String s;
        final NavigableMap<Integer, Object[]> rows = new TreeMap<>(); // c -> {v, l}
    }

    private void fuzz(String format) throws Throwable
    {
        long seed = Long.getLong("suspendable.fuzz.seed", System.nanoTime()); // checkstyle: suppress nearby 'blockSystemPropertyUsage'
        System.err.println("SuspendableLocalReadFuzzTest " + format + " seed " + seed);
        Random random = new Random(seed);
        try (Cluster cluster = init(Cluster.build(3)
                                           .withConfig(c -> c.with(NATIVE_PROTOCOL, GOSSIP, NETWORK)
                                                             .set("read_request_timeout", "10000ms")
                                                             .set("file_cache_enabled", "true")
                                                             .set("file_cache_size", "64MiB")
                                                             .set("disk_access_mode", "standard")
                                                             .set("sstable", Map.of("selected_format", format)))
                                           .start());
             com.datastax.driver.core.Cluster driver = driver(cluster);
             Session session = driver.connect())
        {
            session.execute("CREATE KEYSPACE IF NOT EXISTS ks WITH replication = {'class':'SimpleStrategy','replication_factor':3}");
            session.execute("CREATE TABLE ks.plain (k int, c int, s text static, v text, l list<int>, PRIMARY KEY (k, c)) WITH compression = {'enabled': false}");
            session.execute("CREATE TABLE ks.lz4 (k int, c int, s text static, v text, l list<int>, PRIMARY KEY (k, c)) WITH compression = {'class': 'LZ4Compressor', 'chunk_length_in_kb': 4}");

            Map<String, Partition[]> model = new TreeMap<>();
            for (String table : TABLES)
                model.put(table, write(cluster, session, table, random));

            long baseline = cluster.get(1).callOnInstance(() -> {
                ChunkCache.instance.clear();
                return BufferPools.forChunkCache().usedSizeInBytes();
            });
            long wouldBlockBefore = cluster.get(1).callOnInstance(() -> StorageProxy.inlineReadsWouldBlockCount());

            for (int round = 0; round < 4; round++)
            {
                cluster.get(1).runOnInstance(() -> ChunkCache.instance.clear());
                for (String table : TABLES)
                {
                    // Warm a random prefix of random partitions through the read pool (QUORUM is never inline)
                    PreparedStatement warm = session.prepare("SELECT c FROM ks." + table + " WHERE k = ? LIMIT ?");
                    for (int k = 0; k < PARTITIONS; k++)
                        if (random.nextBoolean())
                            session.execute(warm.bind(k, 1 + random.nextInt(50)).setConsistencyLevel(ConsistencyLevel.QUORUM));
                    check(session, table, model.get(table), random);
                }
            }

            assertTrue("reads must have given up on storage", cluster.get(1).callOnInstance(() -> StorageProxy.inlineReadsWouldBlockCount()) > wouldBlockBefore);
            assertEquals(0L, (long) cluster.get(1).callOnInstance(() -> ReadWouldBlockException.uncheckedStorageReads()));
            for (String table : TABLES)
                assertEquals("suspect sstables in " + table, 0L, (long) cluster.get(1).callOnInstance(() ->
                    Keyspace.open("ks").getColumnFamilyStore(table).getLiveSSTables().stream().filter(SSTableReader::isMarkedSuspect).count()));
            long after = cluster.get(1).callOnInstance(() -> {
                ChunkCache.instance.clear();
                return BufferPools.forChunkCache().usedSizeInBytes();
            });
            assertEquals("chunk-cache buffers still referenced (seed " + seed + ")", baseline, after);
        }
    }

    /** Random partitions in two flushed sstables and a memtable; returns the model. */
    private static Partition[] write(Cluster cluster, Session session, String table, Random random)
    {
        Partition[] model = new Partition[PARTITIONS];
        for (int k = 0; k < PARTITIONS; k++)
            model[k] = new Partition();
        PreparedStatement insert = session.prepare("INSERT INTO ks." + table + " (k, c, v, l) VALUES (?, ?, ?, ?)");
        PreparedStatement setStatic = session.prepare("INSERT INTO ks." + table + " (k, s) VALUES (?, ?)");
        PreparedStatement deleteRow = session.prepare("DELETE FROM ks." + table + " WHERE k = ? AND c = ?");
        PreparedStatement deleteRange = session.prepare("DELETE FROM ks." + table + " WHERE k = ? AND c >= ? AND c <= ?");
        List<Statement> batch = new ArrayList<>();
        for (int pass = 0; pass < 3; pass++)
        {
            for (int k = 0; k < PARTITIONS; k++)
            {
                Partition p = model[k];
                int rows = random.nextInt(4) == 0 ? random.nextInt(5) : random.nextInt(300);
                int valueSize = random.nextBoolean() ? 1 + random.nextInt(40) : 100 + random.nextInt(2500);
                for (int i = 0; i < rows; i++)
                {
                    int c = random.nextInt(400);
                    String v = text(random, valueSize);
                    List<Integer> l = new ArrayList<>();
                    for (int j = random.nextInt(4); j > 0; j--)
                        l.add(random.nextInt());
                    batch.add(insert.bind(k, c, v, l));
                    p.rows.put(c, new Object[]{ v, l });
                }
                if (random.nextInt(3) == 0)
                {
                    p.s = text(random, 1 + random.nextInt(300));
                    batch.add(setStatic.bind(k, p.s));
                }
                for (int i = random.nextInt(6); i > 0; i--)
                {
                    int c = random.nextInt(400);
                    batch.add(deleteRow.bind(k, c));
                    p.rows.remove(c);
                }
                if (random.nextInt(3) == 0)
                {
                    int from = random.nextInt(400), to = from + random.nextInt(60);
                    batch.add(deleteRange.bind(k, from, to));
                    p.rows.subMap(from, true, to, true).clear();
                }
            }
            executeAll(session, batch);
            batch.clear();
            if (pass < 2)
                cluster.forEach(i -> i.flush("ks"));
        }
        return model;
    }

    /** In order: a later delete must follow the insert it removes. */
    private static void executeAll(Session session, List<Statement> statements)
    {
        for (Statement s : statements)
            session.execute(s.setConsistencyLevel(ConsistencyLevel.ALL));
    }

    /** Every partition read inline (CL ONE), whole, limited and reversed, against the model. */
    private static void check(Session session, String table, Partition[] model, Random random)
    {
        PreparedStatement whole = session.prepare("SELECT c, v, l, s FROM ks." + table + " WHERE k = ?");
        PreparedStatement limited = session.prepare("SELECT c, v, l, s FROM ks." + table + " WHERE k = ? LIMIT ?");
        PreparedStatement reversed = session.prepare("SELECT c, v, l, s FROM ks." + table + " WHERE k = ? ORDER BY c DESC LIMIT ?");
        for (int k = 0; k < PARTITIONS; k++)
        {
            Partition p = model[k];
            List<Map.Entry<Integer, Object[]>> expected = new ArrayList<>(p.rows.entrySet());
            int limit = 1 + random.nextInt(40);
            int fetch = random.nextBoolean() ? 5000 : 1 + random.nextInt(30);
            assertRows(table, k, p, expected, session.execute(whole.bind(k).setConsistencyLevel(ConsistencyLevel.ONE).setFetchSize(fetch)).all());
            assertRows(table, k, p, expected.subList(0, Math.min(limit, expected.size())),
                       session.execute(limited.bind(k, limit).setConsistencyLevel(ConsistencyLevel.ONE).setFetchSize(fetch)).all());
            List<Map.Entry<Integer, Object[]>> descending = new ArrayList<>(p.rows.descendingMap().entrySet());
            assertRows(table, k, p, descending.subList(0, Math.min(limit, descending.size())),
                       session.execute(reversed.bind(k, limit).setConsistencyLevel(ConsistencyLevel.ONE).setFetchSize(fetch)).all());
        }
    }

    private static void assertRows(String table, int k, Partition p, List<Map.Entry<Integer, Object[]>> expected, List<Row> actual)
    {
        String where = table + " k=" + k;
        if (expected.isEmpty())
        {
            // A partition with only a static value returns one row with a null clustering
            if (p.s == null)
            {
                assertEquals(where, 0, actual.size());
            }
            else
            {
                assertEquals(where, 1, actual.size());
                assertTrue(where, actual.get(0).isNull("c"));
                assertEquals(where, p.s, actual.get(0).getString("s"));
            }
            return;
        }
        assertEquals(where, expected.size(), actual.size());
        for (int i = 0; i < expected.size(); i++)
        {
            Row row = actual.get(i);
            assertEquals(where, (int) expected.get(i).getKey(), row.getInt("c"));
            assertEquals(where, expected.get(i).getValue()[0], row.getString("v"));
            @SuppressWarnings("unchecked") List<Integer> l = (List<Integer>) expected.get(i).getValue()[1];
            assertEquals(where, l, row.getList("l", Integer.class));
            assertEquals(where, p.s, row.getString("s"));
        }
    }

    private static String text(Random random, int length)
    {
        StringBuilder b = new StringBuilder(length);
        for (int i = 0; i < length; i++)
            b.append((char) ('a' + random.nextInt(26)));
        return b.toString();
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
}
