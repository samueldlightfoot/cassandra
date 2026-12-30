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

package org.apache.cassandra.service;

import java.lang.reflect.Field;
import java.util.Collection;
import java.util.Collections;
import java.util.List;
import java.util.concurrent.Callable;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

import com.datastax.driver.core.PreparedStatement;
import com.datastax.driver.core.Session;

import org.junit.After;
import org.junit.AfterClass;
import org.junit.Before;
import org.junit.BeforeClass;
import org.junit.Test;

import org.apache.cassandra.concurrent.Stage;
import org.apache.cassandra.config.Config;
import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.cql3.CQLStatement;
import org.apache.cassandra.cql3.CQLTester;
import org.apache.cassandra.cql3.QueryEvents;
import org.apache.cassandra.cql3.QueryOptions;
import org.apache.cassandra.cql3.QueryProcessor;
import org.apache.cassandra.cql3.statements.ModificationStatement;
import org.apache.cassandra.db.ColumnFamilyStore;
import org.apache.cassandra.db.ConsistencyLevel;
import org.apache.cassandra.db.IMutation;
import org.apache.cassandra.db.Keyspace;
import org.apache.cassandra.db.Mutation;
import org.apache.cassandra.db.WriteType;
import org.apache.cassandra.db.commitlog.CommitLog;
import org.apache.cassandra.db.partitions.Partition;
import org.apache.cassandra.db.partitions.PartitionUpdate;
import org.apache.cassandra.exceptions.RequestFailure;
import org.apache.cassandra.locator.EndpointsForToken;
import org.apache.cassandra.locator.InetAddressAndPort;
import org.apache.cassandra.locator.Replica;
import org.apache.cassandra.locator.ReplicaPlan;
import org.apache.cassandra.locator.ReplicaPlans;
import org.apache.cassandra.net.Message;
import org.apache.cassandra.net.MessagingService;
import org.apache.cassandra.net.Verb;
import org.apache.cassandra.schema.Schema;
import org.apache.cassandra.tcm.Epoch;
import org.apache.cassandra.transport.Dispatcher;
import org.apache.cassandra.transport.InlineRequests;
import org.apache.cassandra.transport.NativeLoops;
import org.apache.cassandra.transport.messages.ExecuteMessage;
import org.apache.cassandra.transport.messages.ResultMessage;
import org.apache.cassandra.triggers.ITrigger;
import org.apache.cassandra.utils.ByteBufferUtil;
import org.apache.cassandra.utils.FBUtilities;

import io.netty.channel.nio.NioEventLoopGroup;

import static org.apache.cassandra.config.CassandraRelevantProperties.CQL_ASYNC_REQUESTS;
import static org.apache.cassandra.config.CassandraRelevantProperties.CQL_INLINE_WRITES;
import static org.apache.cassandra.config.CassandraRelevantProperties.CQL_INTERNODE_LOOP_CONNECTIONS;
import static org.apache.cassandra.config.CassandraRelevantProperties.CQL_REPLICA_WRITES_ON_LOOP;
import static org.apache.cassandra.config.CassandraRelevantProperties.CQL_WRITE_RESPONSES_ON_LOOP;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertNotNull;
import static org.junit.Assert.assertTrue;

/**
 * Writes coordinated on a native-transport event loop: which qualify, against the live schema, and that a local apply
 * that would wait is redone on the stage alone, after the sends and without failing the write.
 */
public class CqlInlineWriteTest extends CQLTester
{
    private static NioEventLoopGroup loops;

    @BeforeClass
    public static void setUpClass()
    {
        // Read once at class-init, which server preparation triggers
        CQL_ASYNC_REQUESTS.setBoolean(true);
        CQL_INLINE_WRITES.setBoolean(true);
        CQL_WRITE_RESPONSES_ON_LOOP.setBoolean(true);
        CQL_INTERNODE_LOOP_CONNECTIONS.setBoolean(true);
        CQL_REPLICA_WRITES_ON_LOOP.setBoolean(true);
        CQLTester.setUpClass();
        DatabaseDescriptor.setMaterializedViewsEnabled(true);
        // The server's loops are the registered native loops, as NativeTransportService arranges in a node
        loops = new NioEventLoopGroup(2);
        NativeLoops.register(loops);
        requireNetwork(server -> server.withEventLoopGroup(loops), cluster -> {});
        assertTrue(InlineRequests.INLINE_WRITES);
    }

    @AfterClass
    public static void resetProperties()
    {
        NativeLoops.unregister();
        CQL_ASYNC_REQUESTS.reset();
        CQL_INLINE_WRITES.reset();
        CQL_WRITE_RESPONSES_ON_LOOP.reset();
        CQL_INTERNODE_LOOP_CONNECTIONS.reset();
        CQL_REPLICA_WRITES_ON_LOOP.reset();
    }

    private final AtomicInteger sends = new AtomicInteger();

    @Before
    public void setUp()
    {
        createTable("CREATE TABLE %s (k int PRIMARY KEY, v int, l list<int>) WITH memtable = 'trie'");
        sends.set(0);
        // Nothing listens on the fake peer: count its writes and drop them
        MessagingService.instance().outboundSink.add((message, to, type) -> {
            if (message.verb() == Verb.MUTATION_REQ)
                sends.incrementAndGet();
            return false;
        });
    }

    @After
    public void tearDown()
    {
        MessagingService.instance().outboundSink.clear();
        DatabaseDescriptor.setPartitionDenylistEnabled(false);
        DatabaseDescriptor.setDenylistWritesEnabled(false);
    }

    @Test
    public void plainSinglePartitionWritesQualify() throws Throwable
    {
        ModificationStatement insert = statement("INSERT INTO %s (k, v) VALUES (?, ?)");
        for (ConsistencyLevel cl : new ConsistencyLevel[]{ ConsistencyLevel.ONE, ConsistencyLevel.LOCAL_ONE, ConsistencyLevel.QUORUM,
                                                           ConsistencyLevel.LOCAL_QUORUM, ConsistencyLevel.EACH_QUORUM, ConsistencyLevel.ALL })
            assertTrue(cl.toString(), InlineRequests.mayWriteOnLoop(insert, cl));
        assertTrue(InlineRequests.mayWriteOnLoop(statement("UPDATE %s SET v = ? WHERE k = ?"), ConsistencyLevel.QUORUM));
        assertTrue(InlineRequests.mayWriteOnLoop(statement("DELETE FROM %s WHERE k = ?"), ConsistencyLevel.QUORUM));
        assertTrue("appending to a list reads nothing", InlineRequests.mayWriteOnLoop(statement("UPDATE %s SET l = l + ? WHERE k = ?"), ConsistencyLevel.QUORUM));

        createIndex("CREATE INDEX ON %s(v) USING 'sai'");
        assertTrue("a non-vector SAI index qualifies", InlineRequests.mayWriteOnLoop(statement("INSERT INTO %s (k, v) VALUES (?, ?)"), ConsistencyLevel.QUORUM));
    }

    @Test
    public void statementShapesThatWaitAreExcluded() throws Throwable
    {
        ModificationStatement insert = statement("INSERT INTO %s (k, v) VALUES (?, ?)");
        for (ConsistencyLevel cl : new ConsistencyLevel[]{ ConsistencyLevel.ANY, ConsistencyLevel.NODE_LOCAL, ConsistencyLevel.SERIAL, ConsistencyLevel.LOCAL_SERIAL })
            assertFalse(cl.toString(), InlineRequests.mayWriteOnLoop(insert, cl));
        assertFalse("LWT", InlineRequests.mayWriteOnLoop(statement("INSERT INTO %s (k, v) VALUES (?, ?) IF NOT EXISTS"), ConsistencyLevel.QUORUM));
        assertFalse("read before write", InlineRequests.mayWriteOnLoop(statement("UPDATE %s SET l[0] = ? WHERE k = ?"), ConsistencyLevel.QUORUM));
        assertFalse("several partitions", InlineRequests.mayWriteOnLoop(statement("UPDATE %s SET v = ? WHERE k IN (?, ?)"), ConsistencyLevel.QUORUM));
        assertTrue("a native function", InlineRequests.mayWriteOnLoop(statement("INSERT INTO %s (k, v) VALUES (?, abs(?))"), ConsistencyLevel.QUORUM));
        String udf = createFunction(KEYSPACE, "int", "CREATE FUNCTION %s (a int) CALLED ON NULL INPUT RETURNS int LANGUAGE java AS 'return a;'");
        assertFalse("a user-defined function", InlineRequests.mayWriteOnLoop(statement("INSERT INTO %s (k, v) VALUES (?, " + udf + "(?))"), ConsistencyLevel.QUORUM));

        DatabaseDescriptor.setPartitionDenylistEnabled(true);
        DatabaseDescriptor.setDenylistWritesEnabled(true);
        assertFalse("a denylist miss reads synchronously", InlineRequests.mayWriteOnLoop(insert, ConsistencyLevel.QUORUM));
    }

    @Test
    public void tablesThatWaitAreExcluded() throws Throwable
    {
        createTable("CREATE TABLE %s (k int PRIMARY KEY, c counter) WITH memtable = 'trie'");
        assertFalse("counter", InlineRequests.mayWriteOnLoop(statement("UPDATE %s SET c = c + 1 WHERE k = ?"), ConsistencyLevel.QUORUM));

        createTable("CREATE TABLE %s (k int PRIMARY KEY, v int) WITH memtable = 'skiplist'");
        assertFalse("not TrieMemtable", InlineRequests.mayWriteOnLoop(statement("INSERT INTO %s (k, v) VALUES (?, ?)"), ConsistencyLevel.QUORUM));

        createTable("CREATE TABLE %s (k int PRIMARY KEY, v int) WITH memtable = 'trie'");
        createIndex("CREATE INDEX ON %s(v)");
        assertFalse("legacy secondary index", InlineRequests.mayWriteOnLoop(statement("INSERT INTO %s (k, v) VALUES (?, ?)"), ConsistencyLevel.QUORUM));

        createTable("CREATE TABLE %s (k int PRIMARY KEY, v vector<float, 2>) WITH memtable = 'trie'");
        createIndex("CREATE INDEX ON %s(v) USING 'sai'");
        assertFalse("vector index", InlineRequests.mayWriteOnLoop(statement("INSERT INTO %s (k, v) VALUES (?, ?)"), ConsistencyLevel.QUORUM));

        createTable("CREATE TABLE %s (k int PRIMARY KEY, v int) WITH memtable = 'trie' AND transactional_mode = 'full'");
        assertFalse("transactional", InlineRequests.mayWriteOnLoop(statement("INSERT INTO %s (k, v) VALUES (?, ?)"), ConsistencyLevel.QUORUM));

        createTable("CREATE TABLE %s (k int PRIMARY KEY, v int) WITH memtable = 'trie'");
        ModificationStatement insert = statement("INSERT INTO %s (k, v) VALUES (?, ?)");
        execute("CREATE TRIGGER trigger_1 ON %s USING '" + NoOpTrigger.class.getName() + "'");
        assertFalse("trigger", InlineRequests.mayWriteOnLoop(insert, ConsistencyLevel.QUORUM));
        execute("DROP TRIGGER trigger_1 ON %s");
        assertTrue(InlineRequests.mayWriteOnLoop(insert, ConsistencyLevel.QUORUM));

        DatabaseDescriptor.setCDCEnabled(true);
        try
        {
            assertFalse("CDC on the node", InlineRequests.mayWriteOnLoop(insert, ConsistencyLevel.QUORUM));
        }
        finally
        {
            DatabaseDescriptor.setCDCEnabled(false);
        }

        DatabaseDescriptor.setCommitLogSync(Config.CommitLogSync.batch);
        try
        {
            assertFalse("a commit log that waits for the disk", InlineRequests.mayWriteOnLoop(insert, ConsistencyLevel.QUORUM));
        }
        finally
        {
            DatabaseDescriptor.setCommitLogSync(Config.CommitLogSync.periodic);
        }
    }

    @Test
    public void mutationsAreRecheckedWhenCoordinated()
    {
        Mutation mutation = mutation(1);
        assertTrue(InlineRequests.mayCoordinateOnLoop(List.of(mutation), ConsistencyLevel.QUORUM, false));
        assertFalse("logged batch", InlineRequests.mayCoordinateOnLoop(List.of(mutation), ConsistencyLevel.QUORUM, true));
        assertFalse("several partitions", InlineRequests.mayCoordinateOnLoop(List.of(mutation, mutation(2)), ConsistencyLevel.QUORUM, false));
        assertFalse("CL ANY", InlineRequests.mayCoordinateOnLoop(List.of(mutation), ConsistencyLevel.ANY, false));

        PartitionUpdate.SimpleBuilder local = PartitionUpdate.simpleBuilder(Schema.instance.getTableMetadata("system", "local"), "local");
        local.row().add("cluster_name", "x");
        assertFalse("local system keyspace", InlineRequests.mayCoordinateOnLoop(List.of(local.buildAsMutation()), ConsistencyLevel.ONE, false));

        createView("CREATE MATERIALIZED VIEW %s AS SELECT k, v FROM %s WHERE k IS NOT NULL AND v IS NOT NULL PRIMARY KEY (v, k)");
        assertFalse("a view created after the request was decoded", InlineRequests.mayCoordinateOnLoop(List.of(mutation), ConsistencyLevel.QUORUM, false));
    }

    @Test
    public void exclusionsAreReadLiveForEachExecute() throws Throwable
    {
        ResultMessage.Prepared prepared = prepare("INSERT INTO %s (k, v) VALUES (?, ?)");
        ModificationStatement statement = (ModificationStatement) QueryProcessor.instance.getPrepared(prepared.statementId).statement;
        long writes = InlineRequests.inlineWriteCount(), fallbacks = InlineRequests.inlineWriteFallbackCount();
        assertTrue(isInlineWrite(prepared));

        String view = createView("CREATE MATERIALIZED VIEW %s AS SELECT k, v FROM %s WHERE k IS NOT NULL AND v IS NOT NULL PRIMARY KEY (v, k)");
        assertFalse("the statement prepared before the view no longer qualifies", InlineRequests.mayWriteOnLoop(statement, ConsistencyLevel.QUORUM));
        assertFalse(isInlineWrite(reprepareIfEvicted(prepared)));
        dropView(view);
        assertTrue(isInlineWrite(reprepareIfEvicted(prepared)));

        execute("ALTER TABLE %s WITH cdc = true");
        assertFalse("the statement prepared before CDC no longer qualifies", InlineRequests.mayWriteOnLoop(statement, ConsistencyLevel.QUORUM));
        assertFalse(isInlineWrite(reprepareIfEvicted(prepared)));

        assertEquals(2, InlineRequests.inlineWriteCount() - writes);
        assertEquals(2, InlineRequests.inlineWriteFallbackCount() - fallbacks);
    }

    @Test
    public void nativeProtocolWritesAreCoordinatedOnTheirLoop() throws Throwable
    {
        Session session = sessionNet();
        PreparedStatement insert = session.prepare(formatQuery("INSERT INTO %s (k, v) VALUES (?, ?)"));
        ColumnFamilyStore cfs = getCurrentColumnFamilyStore();
        long writes = InlineRequests.inlineWriteCount(), applied = cfs.metric.writeLatency.latency.getCount();
        for (int k = 0; k < 20; k++)
            session.execute(insert.bind(k, k * 10).setConsistencyLevel(k % 2 == 0 ? com.datastax.driver.core.ConsistencyLevel.QUORUM
                                                                                 : com.datastax.driver.core.ConsistencyLevel.ONE));
        assertEquals(20, InlineRequests.inlineWriteCount() - writes);
        assertEquals(20, cfs.metric.writeLatency.latency.getCount() - applied);
        for (int k = 0; k < 20; k++)
            assertRows(execute("SELECT v FROM %s WHERE k = ?", k), row(k * 10));

        PreparedStatement cas = session.prepare(formatQuery("INSERT INTO %s (k, v) VALUES (?, ?) IF NOT EXISTS"));
        long fallbacks = InlineRequests.inlineWriteFallbackCount();
        session.execute(cas.bind(100, 1));
        session.execute(insert.bind(101, 1).setConsistencyLevel(com.datastax.driver.core.ConsistencyLevel.ANY));
        assertEquals("LWT and CL ANY take the request pool", 2, InlineRequests.inlineWriteFallbackCount() - fallbacks);
        assertRows(execute("SELECT v FROM %s WHERE k IN (100, 101)"), row(1), row(1));
    }

    @Test
    public void queryListenersRunOffTheLoop() throws Throwable
    {
        Session session = sessionNet();
        PreparedStatement insert = session.prepare(formatQuery("INSERT INTO %s (k, v) VALUES (?, ?)"));
        AtomicInteger notified = new AtomicInteger(), onLoop = new AtomicInteger();
        QueryEvents.Listener listener = new QueryEvents.Listener()
        {
            @Override
            public void executeSuccess(CQLStatement statement, String query, QueryOptions options, QueryState state, long queryTime, org.apache.cassandra.transport.Message.Response response)
            {
                notified.incrementAndGet();
                if (NativeLoops.currentIndex() >= 0)
                    onLoop.incrementAndGet();
            }
        };
        QueryEvents.instance.registerListener(listener);
        try
        {
            long writes = InlineRequests.inlineWriteCount();
            for (int k = 0; k < 10; k++)
                session.execute(insert.bind(k, k));
            assertEquals(10, notified.get());
            assertEquals("a listener may block, so it must not run on an event loop", 0, onLoop.get());
            assertEquals("no write runs inline while a listener is registered", writes, InlineRequests.inlineWriteCount());
        }
        finally
        {
            QueryEvents.instance.unregisterListener(listener);
        }
    }

    @Test
    public void aLocalApplyThatWouldWaitIsRedoneOnTheStageOnce() throws Throwable
    {
        Session session = sessionNet();
        PreparedStatement insert = session.prepare(formatQuery("INSERT INTO %s (k, v) VALUES (?, ?)"));
        ColumnFamilyStore cfs = getCurrentColumnFamilyStore();
        long gaveUp = InlineRequests.inlineWriteLocalGiveUpCount(), applied = cfs.metric.writeLatency.latency.getCount();
        int writes = 5;
        for (int k = 0; k < writes; k++)
        {
            int key = k;
            // The redo asks for a sync, which ends the lag: lag each write afresh
            withSyncLag(() -> session.execute(insert.bind(key, key).setConsistencyLevel(com.datastax.driver.core.ConsistencyLevel.QUORUM)));
        }
        assertEquals(writes, InlineRequests.inlineWriteLocalGiveUpCount() - gaveUp);
        assertEquals("applied once each", writes, cfs.metric.writeLatency.latency.getCount() - applied);
        for (int k = 0; k < writes; k++)
            assertRows(execute("SELECT v FROM %s WHERE k = ?", k), row(k));
    }

    @Test
    public void aGiveUpRedoesTheApplyButNotTheSends() throws Throwable
    {
        ColumnFamilyStore cfs = getCurrentColumnFamilyStore();
        Mutation mutation = mutation(7);
        Keyspace keyspace = Keyspace.open(KEYSPACE);
        Replica self = ReplicaPlans.forWrite(keyspace, ConsistencyLevel.ONE, mutation.key().getToken(), ReplicaPlans.writeNormal).contacts().selfIfPresent();
        assertNotNull(self);
        Replica peer = Replica.fullReplica(InetAddressAndPort.getByName("127.0.0.250"), self.range());
        EndpointsForToken replicas = EndpointsForToken.of(mutation.key().getToken(), self, peer);
        ReplicaPlan.ForWrite plan = new ReplicaPlan.ForWrite(keyspace, keyspace.getReplicationStrategy(), ConsistencyLevel.ONE,
                                                             EndpointsForToken.empty(mutation.key().getToken()),
                                                             replicas, replicas, replicas, cm -> null, Epoch.EMPTY);
        CountingHandler handler = new CountingHandler(plan);
        long gaveUp = InlineRequests.inlineWriteLocalGiveUpCount(), applied = cfs.metric.writeLatency.latency.getCount();

        withSyncLag(() -> onLoop(() -> {
            StorageProxy.sendToHintedReplicas(mutation, plan, handler, DatabaseDescriptor.getLocator().local().datacenter,
                                              Stage.MUTATION, Dispatcher.RequestTime.forImmediateExecution());
            return null;
        }));
        for (int i = 0; i < 100 && handler.localAcks.get() == 0; i++)
            Thread.sleep(50);

        assertEquals("the local apply gave up", 1, InlineRequests.inlineWriteLocalGiveUpCount() - gaveUp);
        assertEquals("acknowledged once, by the redo", 1, handler.localAcks.get());
        assertEquals("a give-up is not a failure", 0, handler.localFailures.get());
        assertEquals("applied once", 1, cfs.metric.writeLatency.latency.getCount() - applied);
        assertEquals("sent once", 1, sends.get());
        assertRows(execute("SELECT v FROM %s WHERE k = ?", 7), row(7));
    }

    private ModificationStatement statement(String query) throws Throwable
    {
        return (ModificationStatement) QueryProcessor.instance.getPrepared(prepare(query).statementId).statement;
    }

    private Mutation mutation(int k)
    {
        PartitionUpdate.SimpleBuilder builder = PartitionUpdate.simpleBuilder(getCurrentColumnFamilyStore().metadata(), k);
        builder.row().add("v", k);
        return builder.buildAsMutation();
    }

    /** DDL may evict the table's prepared statements; a client would prepare again. */
    private ResultMessage.Prepared reprepareIfEvicted(ResultMessage.Prepared prepared) throws Throwable
    {
        return QueryProcessor.getPreparedNoTouch(prepared.statementId) != null ? prepared : prepare("INSERT INTO %s (k, v) VALUES (?, ?)");
    }

    private static boolean isInlineWrite(ResultMessage.Prepared prepared) throws Exception
    {
        QueryOptions options = QueryOptions.forInternalCalls(ConsistencyLevel.QUORUM, List.of(ByteBufferUtil.bytes(1), ByteBufferUtil.bytes(2)));
        ExecuteMessage execute = new ExecuteMessage(prepared.statementId, prepared.resultMetadataId, options);
        return onLoop(() -> InlineRequests.isInlineWrite(execute));
    }

    private static <T> T onLoop(Callable<T> call) throws Exception
    {
        return loops.next().submit(call).get(10, TimeUnit.SECONDS);
    }

    /** Runs {@code body} with the periodic commit log behind on syncing, so a loop write gives up before appending. */
    private static void withSyncLag(Callable<?> body) throws Exception
    {
        Object service = field(CommitLog.class, "executor").get(CommitLog.instance);
        Field lastSyncedAt = field(service.getClass().getSuperclass(), "lastSyncedAt");
        long synced = lastSyncedAt.getLong(service);
        lastSyncedAt.setLong(service, synced - TimeUnit.HOURS.toNanos(1));
        try
        {
            body.call();
        }
        finally
        {
            // The stage redo requests a sync; never move the clock back over one
            if (lastSyncedAt.getLong(service) < synced)
                lastSyncedAt.setLong(service, synced);
        }
    }

    private static Field field(Class<?> type, String name) throws NoSuchFieldException
    {
        Field field = type.getDeclaredField(name);
        field.setAccessible(true);
        return field;
    }

    private static final class CountingHandler extends WriteResponseHandler<IMutation>
    {
        final AtomicInteger localAcks = new AtomicInteger();
        final AtomicInteger localFailures = new AtomicInteger();

        CountingHandler(ReplicaPlan.ForWrite plan)
        {
            super(plan, WriteType.SIMPLE, null, Dispatcher.RequestTime.forImmediateExecution());
        }

        @Override
        public void onResponse(Message<IMutation> m)
        {
            if (m == null)
                localAcks.incrementAndGet();
            super.onResponse(m);
        }

        @Override
        public void onFailure(InetAddressAndPort from, RequestFailure failure)
        {
            if (from.equals(FBUtilities.getBroadcastAddressAndPort()))
                localFailures.incrementAndGet();
            super.onFailure(from, failure);
        }
    }

    public static class NoOpTrigger implements ITrigger
    {
        public Collection<Mutation> augment(Partition partition)
        {
            return Collections.emptyList();
        }
    }
}
