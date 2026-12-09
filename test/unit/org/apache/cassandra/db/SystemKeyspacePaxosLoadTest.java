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

package org.apache.cassandra.db;

import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.TimeUnit;

import com.google.common.collect.Iterables;

import org.junit.After;
import org.junit.BeforeClass;
import org.junit.Test;

import org.apache.cassandra.SchemaLoader;
import org.apache.cassandra.config.Config.PaxosStatePurging;
import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.cql3.QueryProcessor;
import org.apache.cassandra.db.partitions.PartitionUpdate;
import org.apache.cassandra.db.rows.Row;
import org.apache.cassandra.locator.MetaStrategy;
import org.apache.cassandra.schema.SchemaConstants;
import org.apache.cassandra.schema.TableMetadata;
import org.apache.cassandra.service.paxos.Ballot;
import org.apache.cassandra.service.paxos.Commit;
import org.apache.cassandra.service.paxos.PaxosState;
import org.apache.cassandra.utils.ByteBufferUtil;
import org.apache.cassandra.utils.FBUtilities;

import static org.apache.cassandra.db.SystemKeyspace.PAXOS;
import static org.apache.cassandra.service.paxos.Ballot.Flag.NONE;
import static org.apache.cassandra.service.paxos.BallotGenerator.Global.atUnixMicros;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertNull;

/**
 * SystemKeyspace reads paxos state with a direct read command; it must return exactly what the internal CQL SELECT
 * it replaced returned. That SELECT is kept here as the reference.
 */
public class SystemKeyspacePaxosLoadTest
{
    private static final String KEYSPACE = "PaxosLoadTestKeyspace1";
    private static final String CQL = "SELECT * FROM system." + PAXOS + " WHERE row_key = ? AND cf_id = ?";
    private static TableMetadata metadata;
    private static PaxosStatePurging originalPurging;

    @BeforeClass
    public static void setUpClass() throws Throwable
    {
        SchemaLoader.loadSchema();
        SchemaLoader.schemaDefinition("PaxosLoadTest");
        metadata = Keyspace.open(KEYSPACE).getColumnFamilyStore("Standard1").metadata.get();
        originalPurging = DatabaseDescriptor.paxosStatePurging();
    }

    @After
    public void restorePurging()
    {
        DatabaseDescriptor.setPaxosStatePurging(originalPurging);
    }

    @Test
    public void loadMatchesCql()
    {
        for (PaxosStatePurging purging : PaxosStatePurging.values())
        {
            DatabaseDescriptor.setPaxosStatePurging(purging);
            Map<String, DecoratedKey> states = writeStates();
            assertLoadsMatch(purging.toString(), states);
            Keyspace.open(SchemaConstants.SYSTEM_KEYSPACE_NAME).getColumnFamilyStore(PAXOS).forceBlockingFlush(ColumnFamilyStore.FlushReason.UNIT_TESTS);
            assertLoadsMatch(purging + " flushed", states);
        }
    }

    private static Map<String, DecoratedKey> writeStates()
    {
        long now = FBUtilities.nowInSeconds();
        int ttl = SystemKeyspace.legacyPaxosTtlSec(metadata);
        long base = FBUtilities.timestampMicros();
        Map<String, DecoratedKey> states = new LinkedHashMap<>();

        states.put("none", key());

        DecoratedKey key = states.computeIfAbsent("write promise", k -> key());
        SystemKeyspace.savePaxosWritePromise(key, metadata, ballot(base, 1));

        key = states.computeIfAbsent("read promise", k -> key());
        SystemKeyspace.savePaxosReadPromise(key, metadata, ballot(base, 1));

        key = states.computeIfAbsent("accepted", k -> key());
        SystemKeyspace.savePaxosProposal(new Commit.Accepted(ballot(base, 1), update(key)));

        key = states.computeIfAbsent("accepted with ttl", k -> key());
        SystemKeyspace.savePaxosProposal(new Commit.AcceptedWithTTL(ballot(base, 1), update(key), now + ttl));

        key = states.computeIfAbsent("expired accepted with ttl", k -> key());
        SystemKeyspace.savePaxosProposal(new Commit.AcceptedWithTTL(ballot(base, 1), update(key), now - 1));

        key = states.computeIfAbsent("committed", k -> key());
        SystemKeyspace.savePaxosCommit(new Commit.Committed(ballot(base, 1), update(key)));

        key = states.computeIfAbsent("committed with ttl", k -> key());
        SystemKeyspace.savePaxosCommit(new Commit.CommittedWithTTL(ballot(base, 1), update(key), now + ttl));

        key = states.computeIfAbsent("expired committed with ttl", k -> key());
        SystemKeyspace.savePaxosCommit(new Commit.CommittedWithTTL(ballot(base, 1), update(key), now - 1));

        key = states.computeIfAbsent("committed over accepted", k -> key());
        SystemKeyspace.savePaxosProposal(new Commit.Accepted(ballot(base, 1), update(key)));
        SystemKeyspace.savePaxosCommit(new Commit.Committed(ballot(base, 2), update(key)));

        key = states.computeIfAbsent("accepted before commit", k -> key());
        SystemKeyspace.savePaxosCommit(new Commit.Committed(ballot(base, 2), update(key)));
        SystemKeyspace.savePaxosProposal(new Commit.Accepted(ballot(base, 1), update(key)));

        key = states.computeIfAbsent("everything", k -> key());
        SystemKeyspace.savePaxosCommit(new Commit.Committed(ballot(base, 1), update(key)));
        SystemKeyspace.savePaxosProposal(new Commit.Accepted(ballot(base, 2), update(key)));
        SystemKeyspace.savePaxosWritePromise(key, metadata, ballot(base, 3));
        SystemKeyspace.savePaxosReadPromise(key, metadata, ballot(base, 4));

        // As for LWTs on the CMS log, whose partitioner differs from system.paxos's
        key = MetaStrategy.partitioner.decorateKey(ByteBufferUtil.bytes(System.nanoTime()));
        states.put("foreign partitioner", key);
        SystemKeyspace.savePaxosWritePromise(key, metadata, ballot(base, 1));
        return states;
    }

    private static void assertLoadsMatch(String purging, Map<String, DecoratedKey> states)
    {
        long now = FBUtilities.nowInSeconds();
        // 0 is what PaxosState passes; past TTL and gc_grace expiry exercises expired cells and purging
        for (long nowInSec : new long[]{ 0, now, now + TimeUnit.DAYS.toSeconds(30) })
        {
            for (Map.Entry<String, DecoratedKey> state : states.entrySet())
            {
                String what = purging + ", " + state.getKey() + ", nowInSec=" + nowInSec;
                DecoratedKey key = state.getValue();
                Row expected = cqlRow(key, nowInSec);
                if (nowInSec == 0)
                    assertEquals(what + ": state present", !state.getKey().equals("none"), expected != null);

                assertEquals(what + ": row", expected, SystemKeyspace.loadPaxosRow(key, metadata, nowInSec));
                assertSameSnapshot(what,
                                   SystemKeyspace.paxosState(expected, key, metadata, nowInSec),
                                   SystemKeyspace.loadPaxosState(key, metadata, nowInSec));
            }
        }
    }

    private static Row cqlRow(DecoratedKey key, long nowInSec)
    {
        List<Row> rows = QueryProcessor.executeInternalRawWithNow(nowInSec, CQL, key.getKey(), metadata.id.asUUID()).get(key);
        return rows == null || rows.isEmpty() ? null : Iterables.getOnlyElement(rows);
    }

    private static void assertSameSnapshot(String what, PaxosState.Snapshot expected, PaxosState.Snapshot actual)
    {
        assertEquals(what + ": promised", expected.promised, actual.promised);
        assertEquals(what + ": promisedWrite", expected.promisedWrite, actual.promisedWrite);
        assertSameCommit(what + ": accepted", expected.accepted, actual.accepted);
        assertSameCommit(what + ": committed", expected.committed, actual.committed);
    }

    private static void assertSameCommit(String what, Commit expected, Commit actual)
    {
        if (expected == null)
        {
            assertNull(what, actual);
            return;
        }
        assertEquals(what, expected, actual);
        if (expected instanceof Commit.AcceptedWithTTL)
            assertEquals(what + ": localDeletionTime", ((Commit.AcceptedWithTTL) expected).localDeletionTime, ((Commit.AcceptedWithTTL) actual).localDeletionTime);
        if (expected instanceof Commit.CommittedWithTTL)
            assertEquals(what + ": localDeletionTime", ((Commit.CommittedWithTTL) expected).localDeletionTime, ((Commit.CommittedWithTTL) actual).localDeletionTime);
    }

    private static DecoratedKey key()
    {
        return metadata.partitioner.decorateKey(ByteBufferUtil.bytes("key" + System.nanoTime()));
    }

    private static Ballot ballot(long base, int offset)
    {
        return atUnixMicros(base + offset, NONE);
    }

    private static PartitionUpdate update(DecoratedKey key)
    {
        return Iterables.getOnlyElement(new RowUpdateBuilder(metadata, FBUtilities.timestampMicros(), key.getKey())
                                        .clustering("a").add("val", ByteBufferUtil.bytes(42))
                                        .build().getPartitionUpdates());
    }
}
