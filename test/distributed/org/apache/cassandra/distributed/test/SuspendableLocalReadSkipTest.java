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

import org.apache.cassandra.cache.ChunkCache;
import org.apache.cassandra.distributed.Cluster;
import org.apache.cassandra.service.reads.InlineReads;

import static org.apache.cassandra.config.CassandraRelevantProperties.ASYNC_COORDINATOR_READS;
import static org.apache.cassandra.config.CassandraRelevantProperties.CQL_ASYNC_REQUESTS;
import static org.apache.cassandra.config.CassandraRelevantProperties.CQL_INLINE_READS;
import static org.apache.cassandra.config.CassandraRelevantProperties.SUSPENDABLE_READS;
import static org.apache.cassandra.distributed.test.SuspendableLocalReadTest.CLUSTERINGS;
import static org.apache.cassandra.distributed.test.SuspendableLocalReadTest.KEYS;
import static org.apache.cassandra.distributed.test.SuspendableLocalReadTest.cluster;
import static org.apache.cassandra.distributed.test.SuspendableLocalReadTest.driver;
import static org.apache.cassandra.distributed.test.SuspendableLocalReadTest.populateAndFlush;
import static org.apache.cassandra.distributed.test.SuspendableLocalReadTest.value;
import static org.apache.cassandra.distributed.test.SuspendableLocalReadTest.wouldBlock;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertTrue;

/** Separate from {@link SuspendableLocalReadTest}: one more cluster in that JVM runs it out of heap. */
public class SuspendableLocalReadSkipTest extends TestBaseImpl
{
    @Before
    public void flags()
    {
        CQL_ASYNC_REQUESTS.setString("true");
        CQL_INLINE_READS.setString("true");
        ASYNC_COORDINATOR_READS.setString("true");
        SUSPENDABLE_READS.setString("true");
    }

    @After
    public void resetFlags()
    {
        CQL_ASYNC_REQUESTS.reset();
        CQL_INLINE_READS.reset();
        ASYNC_COORDINATOR_READS.reset();
        SUSPENDABLE_READS.reset();
    }

    @Test
    public void aTableWhoseInlineReadsGiveUpSkipsThemUntilItIsCached() throws Throwable
    {
        try (Cluster cluster = cluster("bti", "1GiB"); com.datastax.driver.core.Cluster driver = driver(cluster); Session session = driver.connect())
        {
            populateAndFlush(cluster, session, "");
            PreparedStatement byKey = session.prepare("SELECT c, v FROM ks.tbl WHERE k = ?");
            for (int i = 0; i < 100; i++)
            {
                cluster.get(1).runOnInstance(() -> ChunkCache.instance.clear());
                readKey(session, byKey, i % KEYS);
            }
            assertTrue("most of 100 uncached reads went straight to the pool", skipped(cluster) > 40);

            for (int i = 0; i < 400; i++)
                readKey(session, byKey, i % KEYS);
            long skipped = skipped(cluster), gaveUp = wouldBlock(cluster);
            for (int i = 0; i < 100; i++)
                readKey(session, byKey, i % KEYS);
            assertEquals("the cached table attempts every read again", skipped, skipped(cluster));
            assertEquals("and every attempt completes inline", gaveUp, wouldBlock(cluster));
        }
    }

    private static void readKey(Session session, PreparedStatement byKey, int k)
    {
        List<Row> rows = session.execute(byKey.bind(k).setConsistencyLevel(ConsistencyLevel.ONE)).all();
        assertEquals("k=" + k, CLUSTERINGS, rows.size());
        for (int c = 0; c < CLUSTERINGS; c++)
            assertEquals(value(k, c), rows.get(c).getInt(1));
    }

    private static long skipped(Cluster cluster)
    {
        return cluster.get(1).callOnInstance(() -> InlineReads.inlineSkippedCount());
    }
}
