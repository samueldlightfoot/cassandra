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

import java.util.List;

import com.datastax.driver.core.ConsistencyLevel;
import com.datastax.driver.core.PreparedStatement;
import com.datastax.driver.core.ResultSet;
import com.datastax.driver.core.Row;
import com.datastax.driver.core.Session;
import com.datastax.driver.core.exceptions.ReadFailureException;

import org.junit.After;
import org.junit.Before;
import org.junit.Test;

import org.apache.cassandra.cache.ChunkCache;
import org.apache.cassandra.db.Keyspace;
import org.apache.cassandra.distributed.Cluster;
import org.apache.cassandra.utils.memory.BufferPools;

import static org.apache.cassandra.config.CassandraRelevantProperties.ASYNC_COORDINATOR_READS;
import static org.apache.cassandra.config.CassandraRelevantProperties.CQL_ASYNC_REQUESTS;
import static org.apache.cassandra.config.CassandraRelevantProperties.CQL_INLINE_READS;
import static org.apache.cassandra.config.CassandraRelevantProperties.SUSPENDABLE_READS;
import static org.apache.cassandra.config.CassandraRelevantProperties.SUSPENDABLE_READS_MIN_HIT_PERCENT;
import static org.apache.cassandra.distributed.test.SuspendableLocalReadTest.CLUSTERINGS;
import static org.apache.cassandra.distributed.test.SuspendableLocalReadTest.cluster;
import static org.apache.cassandra.distributed.test.SuspendableLocalReadTest.driver;
import static org.apache.cassandra.distributed.test.SuspendableLocalReadTest.populateAndFlush;
import static org.apache.cassandra.distributed.test.SuspendableLocalReadTest.wouldBlock;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertTrue;
import static org.junit.Assert.fail;

/**
 * An inline read that gives up partway leaves nothing behind: buffers go back, tombstone warnings reach the client once.
 * Separate from {@link SuspendableLocalReadTest}: more than eight clusters in one dtest JVM run it out of heap.
 */
public class SuspendableLocalReadGiveUpTest extends TestBaseImpl
{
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
}
