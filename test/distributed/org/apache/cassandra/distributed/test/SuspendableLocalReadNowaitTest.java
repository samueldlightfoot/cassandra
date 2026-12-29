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
import com.datastax.driver.core.Row;
import com.datastax.driver.core.Session;

import org.junit.After;
import org.junit.Before;
import org.junit.Test;

import org.apache.cassandra.db.ColumnFamilyStore;
import org.apache.cassandra.distributed.Cluster;
import org.apache.cassandra.io.sstable.format.SSTableReader;
import org.apache.cassandra.io.util.File;
import org.apache.cassandra.io.util.ReadWouldBlockException;
import org.apache.cassandra.utils.FBUtilities;
import org.apache.cassandra.utils.NativeLibrary;

import static org.apache.cassandra.config.CassandraRelevantProperties.ASYNC_COORDINATOR_READS;
import static org.apache.cassandra.config.CassandraRelevantProperties.CQL_ASYNC_REQUESTS;
import static org.apache.cassandra.config.CassandraRelevantProperties.CQL_INLINE_READS;
import static org.apache.cassandra.config.CassandraRelevantProperties.SUSPENDABLE_READS;
import static org.apache.cassandra.config.CassandraRelevantProperties.SUSPENDABLE_READS_MIN_HIT_PERCENT;
import static org.apache.cassandra.config.CassandraRelevantProperties.SUSPENDABLE_READS_NOWAIT;
import static org.apache.cassandra.distributed.test.SuspendableLocalReadTest.CLUSTERINGS;
import static org.apache.cassandra.distributed.test.SuspendableLocalReadTest.KEYS;
import static org.apache.cassandra.distributed.test.SuspendableLocalReadTest.clearChunkCache;
import static org.apache.cassandra.distributed.test.SuspendableLocalReadTest.cluster;
import static org.apache.cassandra.distributed.test.SuspendableLocalReadTest.driver;
import static org.apache.cassandra.distributed.test.SuspendableLocalReadTest.value;
import static org.apache.cassandra.distributed.test.SuspendableLocalReadTest.wouldBlock;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertTrue;
import static org.junit.Assume.assumeTrue;

/** Inline sstable reads read the page cache on the event loop, and give up only past it, with or without the chunk cache. */
public class SuspendableLocalReadNowaitTest extends TestBaseImpl
{
    @Before
    public void flags()
    {
        assumeTrue("preadv2 RWF_NOWAIT is Linux-only", FBUtilities.isLinux);
        // Read once at class-init inside each instance, so they must be set before the instances start.
        CQL_ASYNC_REQUESTS.setString("true");
        CQL_INLINE_READS.setString("true");
        ASYNC_COORDINATOR_READS.setString("true");
        SUSPENDABLE_READS.setString("true");
        SUSPENDABLE_READS_NOWAIT.setString("true");
        SUSPENDABLE_READS_MIN_HIT_PERCENT.setInt(0); // attempt every read, however many give up
    }

    @After
    public void resetFlags()
    {
        CQL_ASYNC_REQUESTS.reset();
        CQL_INLINE_READS.reset();
        ASYNC_COORDINATOR_READS.reset();
        SUSPENDABLE_READS.reset();
        SUSPENDABLE_READS_NOWAIT.reset();
        SUSPENDABLE_READS_MIN_HIT_PERCENT.reset();
    }

    @Test
    public void compressedBti() throws Throwable
    {
        pageCacheThenDevice("bti", "{'class': 'LZ4Compressor', 'chunk_length_in_kb': 4}", "1GiB");
    }

    @Test
    public void compressedBig() throws Throwable
    {
        pageCacheThenDevice("big", "{'class': 'LZ4Compressor', 'chunk_length_in_kb': 4}", "1GiB");
    }

    @Test
    public void uncompressedBti() throws Throwable
    {
        pageCacheThenDevice("bti", "{'enabled': false}", "1GiB");
    }

    @Test
    public void compressedBigWithoutChunkCache() throws Throwable
    {
        pageCacheThenDevice("big", "{'class': 'LZ4Compressor', 'chunk_length_in_kb': 4}", null);
    }

    @Test
    public void uncompressedBtiWithoutChunkCache() throws Throwable
    {
        pageCacheThenDevice("bti", "{'enabled': false}", null);
    }

    private void pageCacheThenDevice(String format, String compression, String fileCacheSize) throws Throwable
    {
        try (Cluster cluster = cluster(format, fileCacheSize); com.datastax.driver.core.Cluster driver = driver(cluster); Session session = driver.connect())
        {
            session.execute("CREATE KEYSPACE IF NOT EXISTS ks WITH replication = {'class':'SimpleStrategy','replication_factor':3}");
            session.execute("CREATE TABLE ks.tbl (k int, c int, v int, PRIMARY KEY (k, c)) WITH compression = " + compression);
            PreparedStatement insert = session.prepare("INSERT INTO ks.tbl (k, c, v) VALUES (?, ?, ?)");
            for (int k = 0; k < KEYS; k++)
                for (int c = 0; c < CLUSTERINGS; c++)
                    session.execute(insert.bind(k, c, value(k, c)).setConsistencyLevel(ConsistencyLevel.ALL));
            cluster.forEach(i -> i.flush("ks"));
            cluster.get(1).runOnInstance(() -> clearChunkCache());

            // Just written, so the sstables are in the page cache: every read completes on the loop
            long blocked = wouldBlock(cluster), fromPageCache = pageCacheReads(cluster);
            readAll(session);
            assertEquals("page-cache reads must not give up", blocked, wouldBlock(cluster));
            assertTrue("sstable reads on the loop read the page cache", pageCacheReads(cluster) > fromPageCache);
            assertEquals(0L, (long) cluster.get(1).callOnInstance(() -> ReadWouldBlockException.uncheckedStorageReads()));

            // Out of both caches: the inline reads give up and are redone on the read pool, with the same rows
            cluster.get(1).runOnInstance(() -> {
                for (SSTableReader sstable : ColumnFamilyStore.getIfExists("ks", "tbl").getLiveSSTables())
                    for (File f : sstable.descriptor.directory.tryList())
                        NativeLibrary.trySkipCache(f.absolutePath(), 0, 0);
                clearChunkCache();
            });
            long misses = pageCacheMisses(cluster);
            readAll(session);
            assertTrue("reads past the page cache give up the loop", wouldBlock(cluster) > blocked);
            assertTrue(pageCacheMisses(cluster) > misses);
        }
    }

    /** Every partition at ONE (inline on node 1), whole and in pages smaller than a partition. */
    private static void readAll(Session session)
    {
        PreparedStatement byKey = session.prepare("SELECT c, v FROM ks.tbl WHERE k = ?");
        for (int k = 0; k < KEYS; k++)
        {
            for (int fetch : new int[]{ CLUSTERINGS, 7 })
            {
                List<Row> rows = session.execute(byKey.bind(k).setConsistencyLevel(ConsistencyLevel.ONE).setFetchSize(fetch)).all();
                assertEquals("k=" + k, CLUSTERINGS, rows.size());
                for (int c = 0; c < CLUSTERINGS; c++)
                {
                    assertEquals(c, rows.get(c).getInt(0));
                    assertEquals(value(k, c), rows.get(c).getInt(1));
                }
            }
        }
    }

    private static long pageCacheReads(Cluster cluster)
    {
        return cluster.get(1).callOnInstance(() -> ReadWouldBlockException.pageCacheReads());
    }

    private static long pageCacheMisses(Cluster cluster)
    {
        return cluster.get(1).callOnInstance(() -> ReadWouldBlockException.pageCacheMisses());
    }
}
