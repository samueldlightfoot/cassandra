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
import java.util.Map;
import java.util.function.Consumer;

import com.datastax.driver.core.ConsistencyLevel;
import com.datastax.driver.core.PreparedStatement;
import com.datastax.driver.core.ResultSet;
import com.datastax.driver.core.Row;
import com.datastax.driver.core.Session;
import com.datastax.driver.core.exceptions.ReadFailureException;
import com.datastax.driver.core.policies.RoundRobinPolicy;
import com.datastax.driver.core.policies.WhiteListPolicy;

import org.junit.After;
import org.junit.Before;
import org.junit.Test;

import org.apache.cassandra.cache.ChunkCache;
import org.apache.cassandra.db.Keyspace;
import org.apache.cassandra.distributed.Cluster;
import org.apache.cassandra.distributed.api.IInstanceConfig;
import org.apache.cassandra.io.util.ReadWouldBlockException;
import org.apache.cassandra.service.StorageProxy;
import org.apache.cassandra.transport.CqlShardRouter;
import org.apache.cassandra.utils.memory.BufferPools;

import static org.apache.cassandra.config.CassandraRelevantProperties.ASYNC_COORDINATOR_READS;
import static org.apache.cassandra.config.CassandraRelevantProperties.CQL_INLINE_READS;
import static org.apache.cassandra.config.CassandraRelevantProperties.SUSPENDABLE_READS;
import static org.apache.cassandra.config.CassandraRelevantProperties.SUSPENDABLE_READS_MIN_HIT_PERCENT;
import static org.apache.cassandra.distributed.api.Feature.GOSSIP;
import static org.apache.cassandra.distributed.api.Feature.NATIVE_PROTOCOL;
import static org.apache.cassandra.distributed.api.Feature.NETWORK;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertTrue;
import static org.junit.Assert.fail;

/** Inline reads (on the netty event loop) of data not in memory give up the loop and are redone on the read pool. */
public class SuspendableLocalReadTest extends TestBaseImpl
{
    static final int KEYS = 40;
    static final int CLUSTERINGS = 30;

    @Before
    public void flags()
    {
        // Read once at class-init inside each instance, so they must be set before the instances start.
        CQL_INLINE_READS.setString("true");
        ASYNC_COORDINATOR_READS.setString("true");
        SUSPENDABLE_READS.setString("true");
        SUSPENDABLE_READS_MIN_HIT_PERCENT.setInt(0); // attempt every read, however many give up
    }

    @After
    public void resetFlags()
    {
        CQL_INLINE_READS.reset();
        ASYNC_COORDINATOR_READS.reset();
        SUSPENDABLE_READS.reset();
        SUSPENDABLE_READS_MIN_HIT_PERCENT.reset();
    }

    @Test
    public void coldBtiReadsAreRedoneOnThePoolAndWarmReadsStayInline() throws Throwable
    {
        coldThenWarm("bti", "");
    }

    @Test
    public void coldBigReadsAreRedoneOnThePoolAndWarmReadsStayInline() throws Throwable
    {
        coldThenWarm("big", "");
    }

    @Test
    public void coldReadsThroughTheRowCacheAreCorrect() throws Throwable
    {
        coldThenWarm("bti", " AND caching = {'keys': 'ALL', 'rows_per_partition': 'ALL'}");
    }

    /** The default warning path (read thresholds off): the abandoned attempt must not warn as well as the redo. */
    @Test
    public void aTombstoneWarningCountedBeforeGivingUpIsSentOnce() throws Throwable
    {
        try (Cluster cluster = cluster("bti", "1GiB", c -> c.set("read_thresholds_enabled", false).set("tombstone_warn_threshold", 5));
             com.datastax.driver.core.Cluster driver = driver(cluster);
             Session session = driver.connect())
        {
            session.execute("CREATE KEYSPACE IF NOT EXISTS ks WITH replication = {'class':'SimpleStrategy','replication_factor':3}");
            session.execute("CREATE TABLE ks.wide (k int, c int, v text, PRIMARY KEY (k, c)) WITH compression = {'enabled': false}");
            PreparedStatement insert = session.prepare("INSERT INTO ks.wide (k, c, v) VALUES (?, ?, ?)");
            String filler = "x".repeat(200);
            for (int c = 0; c < 2000; c++)
                session.execute(insert.bind(1, c, filler + c).setConsistencyLevel(ConsistencyLevel.ALL));
            PreparedStatement delete = session.prepare("DELETE FROM ks.wide WHERE k = ? AND c = ?");
            for (int c = 0; c < 20; c++)
                session.execute(delete.bind(1, c).setConsistencyLevel(ConsistencyLevel.ALL));
            cluster.forEach(i -> i.flush("ks"));
            cluster.get(1).runOnInstance(() -> ChunkCache.instance.clear());

            // Caches the partition's first data chunk only: its 20 tombstones and the first live row
            PreparedStatement first = session.prepare("SELECT c FROM ks.wide WHERE k = ? LIMIT 1");
            assertEquals(20, session.execute(first.bind(1).setConsistencyLevel(ConsistencyLevel.QUORUM)).one().getInt(0));

            long before = wouldBlock(cluster);
            PreparedStatement all = session.prepare("SELECT c FROM ks.wide WHERE k = ?");
            ResultSet rs = session.execute(all.bind(1).setConsistencyLevel(ConsistencyLevel.ONE).setFetchSize(5000));
            assertEquals(1980, rs.all().size());
            assertTrue("the read must count the tombstones, then give up on a later chunk", wouldBlock(cluster) > before);
            List<String> warnings = rs.getExecutionInfo().getWarnings();
            assertEquals(warnings.toString(), 1, warnings.size());
        }
    }

    @Test
    public void btiGiveUpInsideAnIndexedPartitionReleasesItsBuffers() throws Throwable
    {
        giveUpInsideAnIndexedPartition("bti");
    }

    @Test
    public void bigGiveUpInsideAnIndexedPartitionReleasesItsBuffers() throws Throwable
    {
        giveUpInsideAnIndexedPartition("big");
    }

    /**
     * Reading an indexed partition opens its row index, then the data. With the index chunk cached and the data chunk
     * not, the read gives up after it has pinned the index chunk; every buffer must still go back.
     */
    private void giveUpInsideAnIndexedPartition(String format) throws Throwable
    {
        try (Cluster cluster = cluster(format, "1GiB"); com.datastax.driver.core.Cluster driver = driver(cluster); Session session = driver.connect())
        {
            session.execute("CREATE KEYSPACE IF NOT EXISTS ks WITH replication = {'class':'SimpleStrategy','replication_factor':3}");
            session.execute("CREATE TABLE ks.wide (k int, c int, v text, PRIMARY KEY (k, c)) WITH compression = {'enabled': false}");
            PreparedStatement insert = session.prepare("INSERT INTO ks.wide (k, c, v) VALUES (?, ?, ?)");
            String filler = "x".repeat(200);
            for (int c = 0; c < 2000; c++)
                session.execute(insert.bind(1, c, filler + c).setConsistencyLevel(ConsistencyLevel.ALL));
            cluster.forEach(i -> i.flush("ks"));

            long baseline = cluster.get(1).callOnInstance(() -> {
                ChunkCache.instance.clear();
                return BufferPools.forChunkCache().usedSizeInBytes();
            });
            // Inline reads need the partition key as a bind marker, and no clustering slice. The reader of an indexed
            // partition opens the row index before it seeks into the data, whatever the slice.
            PreparedStatement firstRows = session.prepare("SELECT c, v FROM ks.wide WHERE k = ? LIMIT 5");
            // QUORUM: the local read runs on the read pool, outside the scope, and caches index and data chunks
            assertEquals(5, session.execute(firstRows.bind(1).setConsistencyLevel(ConsistencyLevel.QUORUM)).all().size());
            cluster.get(1).runOnInstance(() -> Keyspace.open("ks").getColumnFamilyStore("wide").getLiveSSTables()
                                                       .forEach(sstable -> ChunkCache.instance.invalidateFile(sstable.getFilename())));

            long before = wouldBlock(cluster);
            List<Row> rows = session.execute(firstRows.bind(1).setConsistencyLevel(ConsistencyLevel.ONE)).all();
            assertEquals(5, rows.size());
            assertEquals(0, rows.get(0).getInt(0));
            assertTrue("the inline read must give up on the uncached data chunk", wouldBlock(cluster) > before);

            long after = cluster.get(1).callOnInstance(() -> {
                ChunkCache.instance.clear();
                return BufferPools.forChunkCache().usedSizeInBytes();
            });
            assertEquals("chunk-cache buffers still referenced after the cache is cleared", baseline, after);
        }
    }

    @Test
    public void withoutChunkCacheSstableReadsGiveUpInsteadOfBlocking() throws Throwable
    {
        try (Cluster cluster = cluster("bti", null); com.datastax.driver.core.Cluster driver = driver(cluster); Session session = driver.connect())
        {
            populateAndFlush(cluster, session, "");
            readAll(session, ConsistencyLevel.ONE);
            assertTrue("inline sstable reads must give up the event loop", wouldBlock(cluster) > 0);
            assertTrue("and finish on the request pool", cluster.get(1).callOnInstance(() -> StorageProxy.inlineReadsResumedCount()) > 0);
        }
    }

    @Test
    public void inactiveWithoutAsyncCoordinatorReads() throws Throwable
    {
        ASYNC_COORDINATOR_READS.setString("false");
        try (Cluster cluster = cluster("bti", "1GiB"); com.datastax.driver.core.Cluster driver = driver(cluster); Session session = driver.connect())
        {
            populateAndFlush(cluster, session, "");
            readAll(session, ConsistencyLevel.ONE);
            assertEquals(0L, wouldBlock(cluster));
        }
    }

    @Test
    public void tombstoneWarningsAndFailuresSurviveTheRedo() throws Throwable
    {
        try (Cluster cluster = cluster("bti", "1GiB", c -> c.set("read_thresholds_enabled", true)
                                                            .set("tombstone_warn_threshold", 5)
                                                            .set("tombstone_failure_threshold", 20));
             com.datastax.driver.core.Cluster driver = driver(cluster);
             Session session = driver.connect())
        {
            populateAndFlush(cluster, session, "");
            PreparedStatement delete = session.prepare("DELETE FROM ks.tbl WHERE k = ? AND c = ?");
            for (int c = 0; c < 10; c++)
                session.execute(delete.bind(1, c).setConsistencyLevel(ConsistencyLevel.ALL));
            for (int c = 0; c < CLUSTERINGS; c++)
                session.execute(delete.bind(2, c).setConsistencyLevel(ConsistencyLevel.ALL));
            cluster.forEach(i -> i.flush("ks"));
            cluster.get(1).runOnInstance(() -> ChunkCache.instance.clear());

            PreparedStatement byKey = session.prepare("SELECT c, v FROM ks.tbl WHERE k = ?");
            long before = wouldBlock(cluster);
            ResultSet rs = session.execute(byKey.bind(1).setConsistencyLevel(ConsistencyLevel.ONE));
            assertEquals(CLUSTERINGS - 10, rs.all().size());
            List<String> warnings = rs.getExecutionInfo().getWarnings();
            assertEquals(warnings.toString(), 1, warnings.size());
            assertTrue(warnings.get(0), warnings.get(0).contains("tombstone"));
            assertTrue("the read was redone on the pool", wouldBlock(cluster) > before);

            try
            {
                session.execute(byKey.bind(2).setConsistencyLevel(ConsistencyLevel.ONE));
                fail("too many tombstones must fail the read");
            }
            catch (ReadFailureException expected)
            {
            }
        }
    }

    private void coldThenWarm(String format, String tableOptions) throws Throwable
    {
        try (Cluster cluster = cluster(format, "1GiB"); com.datastax.driver.core.Cluster driver = driver(cluster); Session session = driver.connect())
        {
            assertTrue(cluster.get(1).callOnInstance(() -> CqlShardRouter.INLINE_READS));
            populateAndFlush(cluster, session, tableOptions);

            long inlined = cluster.get(1).callOnInstance(() -> CqlShardRouter.inlineReadCount());
            readAll(session, ConsistencyLevel.ONE);
            assertTrue("every read ran inline", cluster.get(1).callOnInstance(() -> CqlShardRouter.inlineReadCount()) >= inlined + 2 * KEYS);
            long cold = wouldBlock(cluster);
            assertTrue("cold reads must give up the event loop", cold > 0);
            assertTrue("and finish on the request pool", cluster.get(1).callOnInstance(() -> StorageProxy.inlineReadsResumedCount()) > 0);

            readAll(session, ConsistencyLevel.ONE);
            assertEquals("warm reads find every chunk in the cache", cold, wouldBlock(cluster));

            // Not inline: the local read runs on the read pool, outside the scope
            readAll(session, ConsistencyLevel.QUORUM);
            readAll(session, ConsistencyLevel.ALL);
            assertEquals(0L, (long) cluster.get(1).callOnInstance(() -> ReadWouldBlockException.uncheckedStorageReads()));
        }
    }

    /** Every partition whole, then in pages smaller than a partition (each page a separate read). */
    private static void readAll(Session session, ConsistencyLevel cl)
    {
        PreparedStatement byKey = session.prepare("SELECT c, v FROM ks.tbl WHERE k = ?");
        for (int k = 0; k < KEYS; k++)
        {
            for (int fetch : new int[]{ CLUSTERINGS, 7 })
            {
                List<Row> rows = session.execute(byKey.bind(k).setConsistencyLevel(cl).setFetchSize(fetch)).all();
                assertEquals(cl + " k=" + k, CLUSTERINGS, rows.size());
                for (int c = 0; c < CLUSTERINGS; c++)
                {
                    assertEquals(c, rows.get(c).getInt(0));
                    assertEquals(value(k, c), rows.get(c).getInt(1));
                }
            }
        }
    }

    static void populateAndFlush(Cluster cluster, Session session, String tableOptions)
    {
        session.execute("CREATE KEYSPACE IF NOT EXISTS ks WITH replication = {'class':'SimpleStrategy','replication_factor':3}");
        session.execute("CREATE TABLE ks.tbl (k int, c int, v int, PRIMARY KEY (k, c)) WITH compression = {'enabled': false}" + tableOptions);
        PreparedStatement insert = session.prepare("INSERT INTO ks.tbl (k, c, v) VALUES (?, ?, ?)");
        for (int k = 0; k < KEYS; k++)
            for (int c = 0; c < CLUSTERINGS; c++)
                session.execute(insert.bind(k, c, value(k, c)).setConsistencyLevel(ConsistencyLevel.ALL));
        cluster.forEach(i -> i.flush("ks"));
        cluster.get(1).runOnInstance(() -> clearChunkCache());
    }

    static void clearChunkCache()
    {
        if (ChunkCache.instance != null)
            ChunkCache.instance.clear();
    }

    static long wouldBlock(Cluster cluster)
    {
        return cluster.get(1).callOnInstance(() -> StorageProxy.inlineReadsWouldBlockCount());
    }

    static int value(int k, int c)
    {
        return k * 1000 + c;
    }

    /** A null fileCacheSize leaves the chunk cache off, as shipped. */
    static Cluster cluster(String format, String fileCacheSize) throws Throwable
    {
        return cluster(format, fileCacheSize, c -> {});
    }

    private static Cluster cluster(String format, String fileCacheSize, Consumer<IInstanceConfig> config) throws Throwable
    {
        return init(Cluster.build(3)
                           .withConfig(c -> {
                               c.with(NATIVE_PROTOCOL, GOSSIP, NETWORK)
                                .set("read_request_timeout", "5000ms")
                                .set("file_cache_enabled", fileCacheSize != null)
                                .set("disk_access_mode", "standard")
                                .set("row_cache_size", "16MiB")
                                .set("sstable", Map.of("selected_format", format));
                               if (fileCacheSize != null)
                                   c.set("file_cache_size", fileCacheSize);
                               config.accept(c);
                           })
                           .start());
    }

    /** Coordinates every request on node 1. */
    static com.datastax.driver.core.Cluster driver(Cluster cluster)
    {
        InetSocketAddress node1 = new InetSocketAddress(cluster.get(1).broadcastAddress().getAddress(), 9042);
        return com.datastax.driver.core.Cluster.builder()
                                               .addContactPoint(cluster.get(1).broadcastAddress().getHostString())
                                               .withLoadBalancingPolicy(new WhiteListPolicy(new RoundRobinPolicy(), Collections.singletonList(node1)))
                                               .build();
    }
}
