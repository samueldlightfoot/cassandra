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

package org.apache.cassandra.transport;

import java.nio.ByteBuffer;
import java.util.Collection;
import java.util.List;
import java.util.Set;
import java.util.concurrent.TimeUnit;

import com.codahale.metrics.Counter;
import com.github.benmanes.caffeine.cache.Cache;
import com.github.benmanes.caffeine.cache.Caffeine;
import com.google.common.annotations.VisibleForTesting;
import com.google.common.collect.Lists;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import org.apache.cassandra.auth.AuthenticatedUser;
import org.apache.cassandra.auth.IResource;
import org.apache.cassandra.auth.Permission;
import org.apache.cassandra.auth.Resources;
import org.apache.cassandra.auth.Roles;
import org.apache.cassandra.concurrent.ImmediateExecutor;
import org.apache.cassandra.config.Config;
import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.cql3.QueryEvents;
import org.apache.cassandra.cql3.QueryHandler;
import org.apache.cassandra.cql3.QueryProcessor;
import org.apache.cassandra.cql3.functions.Function;
import org.apache.cassandra.cql3.restrictions.StatementRestrictions;
import org.apache.cassandra.cql3.statements.BatchStatement;
import org.apache.cassandra.cql3.statements.ModificationStatement;
import org.apache.cassandra.cql3.statements.SelectStatement;
import org.apache.cassandra.db.ColumnFamilyStore;
import org.apache.cassandra.db.ConsistencyLevel;
import org.apache.cassandra.db.DecoratedKey;
import org.apache.cassandra.db.IMutation;
import org.apache.cassandra.db.Keyspace;
import org.apache.cassandra.db.Mutation;
import org.apache.cassandra.db.partitions.PartitionUpdate;
import org.apache.cassandra.locator.Replica;
import org.apache.cassandra.metrics.ClientMetrics;
import org.apache.cassandra.metrics.DefaultNameFactory;
import org.apache.cassandra.schema.Schema;
import org.apache.cassandra.schema.SchemaConstants;
import org.apache.cassandra.schema.TableMetadata;
import org.apache.cassandra.schema.Views;
import org.apache.cassandra.service.ClientState;
import org.apache.cassandra.service.consensus.TransactionalMode;
import org.apache.cassandra.tcm.ClusterMetadata;
import org.apache.cassandra.transport.messages.BatchMessage;
import org.apache.cassandra.transport.messages.ExecuteMessage;
import org.apache.cassandra.utils.ByteBufferUtil;
import org.apache.cassandra.utils.NoSpamLogger;
import org.apache.cassandra.utils.Pair;

import static org.apache.cassandra.config.CassandraRelevantProperties.ASYNC_COORDINATOR_READS;
import static org.apache.cassandra.config.CassandraRelevantProperties.CQL_ASYNC_REQUESTS;
import static org.apache.cassandra.config.CassandraRelevantProperties.CQL_INLINE_READS;
import static org.apache.cassandra.config.CassandraRelevantProperties.CQL_INLINE_WRITES;
import static org.apache.cassandra.config.CassandraRelevantProperties.CQL_INTERNODE_LOOP_CONNECTIONS;
import static org.apache.cassandra.config.CassandraRelevantProperties.CQL_QUORUM_INLINE_READS;
import static org.apache.cassandra.config.CassandraRelevantProperties.CQL_REPLICA_WRITES_ON_LOOP;
import static org.apache.cassandra.config.CassandraRelevantProperties.CQL_WRITE_RESPONSES_ON_LOOP;
import static org.apache.cassandra.metrics.CassandraMetricsRegistry.Metrics;

/**
 * Decides whether a native-transport request may run to completion on the event loop that decoded it.
 *
 * <p>This runs on the netty loop, where an escaping throw would close the connection. Every path is
 * therefore wrapped: any failure (including the {@code OptionsWithNames} assertion on named-value
 * requests) returns false, and the caller submits to the request pool exactly as before.
 *
 * <p>Inline reads ({@link #INLINE_READS}) take prepared single-partition reads at CL ONE/LOCAL_ONE when this node
 * is a full replica of the key, at any RF: the read executor then contacts only the local replica, so the event
 * loop running it never waits on another node.
 *
 * <p>With {@link #QUORUM_INLINE_READS}, QUORUM and LOCAL_QUORUM reads of those shapes run inline too. The event loop
 * does not wait for replicas: the read sends its requests and returns, and the replies resume it on the same loop.
 *
 * <p>Inline writes ({@link #INLINE_WRITES}) coordinate a plain single-partition write on the event loop that decoded
 * it. Its exclusions depend on the live schema, so they are checked for every request, never memoized.
 *
 * <p>Skeleton scope: single-column partition keys only. A composite key needs {@code CompositeType}
 * assembly from the bound components; until that is built such reads fall back (correct, unoptimized).
 */
public final class InlineRequests
{
    private static final Logger logger = LoggerFactory.getLogger(InlineRequests.class);
    private static final NoSpamLogger noSpamLogger = NoSpamLogger.getLogger(logger, 1, TimeUnit.MINUTES);
    // Counters live under the native-transport "Client" metric group (a statically-registered group),
    // mirroring the internode sibling which registers under "Messaging"; a bespoke group would need
    // registering in CassandraMetricsRegistry.metricGroups or the counter registration throws.
    private static final DefaultNameFactory FACTORY = new DefaultNameFactory(ClientMetrics.TYPE_NAME);

    /** Run a routable read to completion on the event loop that decoded it ({@link #isInlineRead}). Read once at
     *  startup. */
    public static final boolean INLINE_READS = CQL_INLINE_READS.getBoolean() && CQL_ASYNC_REQUESTS.getBoolean();

    /** {@link #INLINE_READS} at QUORUM and LOCAL_QUORUM, which needs the coordinator to wait without blocking. Read
     *  once at startup. */
    public static final boolean QUORUM_INLINE_READS =
        INLINE_READS && CQL_QUORUM_INLINE_READS.getBoolean() && ASYNC_COORDINATOR_READS.getBoolean();

    /** Coordinate an eligible write on the event loop that decoded it ({@link #isInlineWrite}). Its local apply needs
     *  the write scope of replica writes on loops; its sends, the loop connections; its acknowledgements, the request's
     *  loop. Read from the properties, not ResponseLoopRouter's constant, whose initialization reads this class. Read
     *  once at startup. */
    public static final boolean INLINE_WRITES = CQL_INLINE_WRITES.getBoolean()
                                                && CQL_WRITE_RESPONSES_ON_LOOP.getBoolean()
                                                && CQL_INTERNODE_LOOP_CONNECTIONS.getBoolean()
                                                && CQL_REPLICA_WRITES_ON_LOOP.getBoolean()
                                                && CQL_ASYNC_REQUESTS.getBoolean();

    static
    {
        if (CQL_INLINE_WRITES.getBoolean() && !INLINE_WRITES)
            logger.warn("{} is set but inactive: it needs {}, {} and {}",
                        CQL_INLINE_WRITES.getKey(), CQL_WRITE_RESPONSES_ON_LOOP.getKey(),
                        CQL_INTERNODE_LOOP_CONNECTIONS.getKey(), CQL_REPLICA_WRITES_ON_LOOP.getKey());
    }

    /** Reads run inline on the event loop that decoded them. */
    private static final Counter inlineReads = Metrics.counter(FACTORY.createMetricName("CqlInlineReads"));
    /** The subset of {@link #inlineReads} at QUORUM or LOCAL_QUORUM. */
    private static final Counter quorumInlineReads = Metrics.counter(FACTORY.createMetricName("CqlQuorumInlineReads"));
    /** Writes coordinated on the event loop that decoded them. */
    private static final Counter inlineWrites = Metrics.counter(FACTORY.createMetricName("CqlInlineWrites"));
    /** Writes left on the request pool: ineligible when decoded, or when coordinated with the mutation in hand. */
    private static final Counter inlineWriteFallbacks = Metrics.counter(FACTORY.createMetricName("CqlInlineWriteFallbacks"));
    /** Inline writes whose local apply would have waited, so it was redone on {@code Stage.MUTATION}. */
    private static final Counter inlineWriteLocalGiveUps = Metrics.counter(FACTORY.createMetricName("CqlInlineWriteLocalGiveUps"));

    // The invariant part of the read predicate (everything derived from the statement's frozen metadata snapshot
    // and fixed CQL shape) costs an isLocalSystemKeyspace scan and a keyspace lookup per request. Memoize it per
    // statement. Weak keys: the entry is collected once the statement is GC'd after the
    // prepared-statement cache evicts it, and any table schema change re-prepares to a NEW statement object,
    // so a stale metadata snapshot can never be served. The value never references the statement key.
    // Maintenance on the calling thread: the default, the common pool, would start its workers from a pinned loop,
    // and they would keep its CPU.
    private static final Cache<SelectStatement, Plan> PLANS = Caffeine.newBuilder().weakKeys().executor(ImmediateExecutor.INSTANCE).build();

    private InlineRequests() {}

    public static long inlineReadCount() { return inlineReads.getCount(); }
    public static long quorumInlineReadCount() { return quorumInlineReads.getCount(); }
    public static long inlineWriteCount() { return inlineWrites.getCount(); }
    public static long inlineWriteFallbackCount() { return inlineWriteFallbacks.getCount(); }
    public static long inlineWriteLocalGiveUpCount() { return inlineWriteLocalGiveUps.getCount(); }

    public static void markInlineWriteLocalGiveUp()
    {
        inlineWriteLocalGiveUps.inc();
    }

    /**
     * @return true if {@code request} is a read this node can serve alone, so it may run to completion on the
     *         netty event loop that decoded it ({@link #INLINE_READS}). Never throws.
     */
    public static boolean isInlineRead(Message.Request request)
    {
        if (!INLINE_READS)
            return false;

        try
        {
            InlineRead read = resolve(request);
            if (read == null)
                return false;
            inlineReads.inc();
            if (read == InlineRead.QUORUM)
                quorumInlineReads.inc();
            return true;
        }
        catch (Throwable t)
        {
            noSpamLogger.warn("CQL inline-read check failed; using the NTR pool", t);
            return false;
        }
    }

    /**
     * @return true if {@code request} is a write that may be coordinated on the event loop running this, which
     *         decoded it ({@link #INLINE_WRITES}). Never throws.
     */
    public static boolean isInlineWrite(Message.Request request)
    {
        if (!INLINE_WRITES)
            return false;

        try
        {
            if (request instanceof BatchMessage)
                return inlineWriteFallback();
            // The full query and audit logs' listeners may block
            if (!(request instanceof ExecuteMessage) || QueryEvents.instance.hasListeners())
                return false;
            // Custom query handlers run arbitrary code in getPrepared/execute
            if (!(ClientState.getCQLQueryHandler() instanceof QueryProcessor))
                return false;
            ExecuteMessage exec = (ExecuteMessage) request;
            // Policy-neutral lookup, as for reads: a miss re-prepares on the request pool
            QueryHandler.Prepared prepared = QueryProcessor.getPreparedNoTouch(exec.statementId);
            if (prepared == null)
                return false;
            if (prepared.statement instanceof BatchStatement)
                return inlineWriteFallback();
            if (!(prepared.statement instanceof ModificationStatement))
                return false;
            // Only a registered loop's thread takes the local apply's non-blocking path
            ModificationStatement statement = (ModificationStatement) prepared.statement;
            if (NativeLoops.currentIndex() < 0 || !mayWriteOnLoop(statement, exec.options.getConsistency())
                || !authorizationIsCached(request, statement.metadata(), Permission.MODIFY))
                return inlineWriteFallback();
            inlineWrites.inc();
            return true;
        }
        catch (Throwable t)
        {
            noSpamLogger.warn("CQL inline-write check failed; using the NTR pool", t);
            return inlineWriteFallback();
        }
    }

    /**
     * True if {@code stmt} at {@code cl} never waits when coordinated on an event loop, against the live schema. LWTs
     * run Paxos, counters a locked read-modify-write, and list operations by index a read; IN on the key writes
     * several partitions; a denylist miss reads synchronously; transient replicas may wait to write more replicas;
     * a user-defined function may wait on its own executor.
     */
    @VisibleForTesting
    public static boolean mayWriteOnLoop(ModificationStatement stmt, ConsistencyLevel cl)
    {
        if (!isInlineWriteLevel(cl) || stmt.hasConditions() || stmt.isCounter() || stmt.requiresRead() || stmt.isVirtual()
            || stmt.getRestrictions().keyIsInRelation() || writeDenylistActive() || !allNative(stmt.getFunctions()))
            return false;

        TableMetadata metadata = stmt.metadata();
        if (SchemaConstants.isLocalSystemKeyspace(metadata.keyspace))
            return false;
        ColumnFamilyStore cfs = ColumnFamilyStore.getIfExists(metadata.id);
        return cfs != null && tableMayWriteOnLoop(cfs);
    }

    /**
     * As {@link #mayWriteOnLoop}, with the mutations in hand: the schema may have changed since the request was
     * decoded. A logged batch or a view update writes a batchlog and waits for it; triggers run user code; CL ANY
     * hints synchronously.
     */
    public static boolean mayCoordinateOnLoop(Collection<? extends IMutation> mutations, ConsistencyLevel cl, boolean atomically)
    {
        if (atomically || mutations.size() != 1 || !isInlineWriteLevel(cl) || writeDenylistActive())
            return false;
        IMutation mutation = mutations.iterator().next();
        if (!(mutation instanceof Mutation) || SchemaConstants.isLocalSystemKeyspace(mutation.getKeyspaceName()))
            return false;
        for (PartitionUpdate update : mutation.getPartitionUpdates())
        {
            // The trigger executor reads the update's own metadata
            if (!update.metadata().triggers.isEmpty())
                return false;
            ColumnFamilyStore cfs = ColumnFamilyStore.getIfExists(update.metadata().id);
            if (cfs == null || !tableMayWriteOnLoop(cfs))
                return false;
        }
        return true;
    }

    /**
     * True if a write to {@code cfs}, as its schema stands now, can be coordinated and applied on an event loop:
     * no triggers, views or CDC, not managed by a transaction system, and a table the write scope covers. Only
     * periodic commit logs let a loop write without waiting for the disk.
     */
    private static boolean tableMayWriteOnLoop(ColumnFamilyStore cfs)
    {
        TableMetadata metadata = cfs.metadata();
        if (!metadata.triggers.isEmpty() || metadata.params.cdc || DatabaseDescriptor.isCDCEnabled()
            || DatabaseDescriptor.getCommitLogSync() != Config.CommitLogSync.periodic
            || metadata.params.transactionalMode != TransactionalMode.off
            || metadata.params.transactionalMigrationFrom.isMigrating())
            return false;
        Keyspace keyspace = cfs.keyspace;
        if (keyspace.getReplicationStrategy().hasTransientReplicas())
            return false;
        Views views = keyspace.getMetadata().views;
        if (!views.isEmpty() && views.forTable(metadata.id).iterator().hasNext())
            return false;
        return cfs.writesMayRunOnLoop(cfs.getCurrentMemtable());
    }

    private static boolean isInlineWriteLevel(ConsistencyLevel cl)
    {
        if (cl == null)
            return false;
        switch (cl)
        {
            case ONE:
            case TWO:
            case THREE:
            case QUORUM:
            case ALL:
            case LOCAL_QUORUM:
            case EACH_QUORUM:
            case LOCAL_ONE:
                return true;
            default:
                // ANY hints synchronously, NODE_LOCAL applies synchronously, serial levels are not for plain writes
                return false;
        }
    }

    private static boolean writeDenylistActive()
    {
        return DatabaseDescriptor.getPartitionDenylistEnabled() && DatabaseDescriptor.getDenylistWritesEnabled();
    }

    public static void markInlineWriteFallback()
    {
        inlineWriteFallbacks.inc();
    }

    private static boolean inlineWriteFallback()
    {
        inlineWriteFallbacks.inc();
        return false;
    }

    /**
     * Whether {@code request} is a prepared single-partition read that may run inline, and at which level; null if it
     * may not. May throw (e.g. the OptionsWithNames named-value assertion) — callers on the netty loop must catch.
     */
    private static InlineRead resolve(Message.Request request)
    {
        // The full query and audit logs' listeners may block
        if (!(request instanceof ExecuteMessage) || QueryEvents.instance.hasListeners())
            return null;

        // Custom query handlers run arbitrary code in getPrepared/execute; only route the built-in one.
        if (!(ClientState.getCQLQueryHandler() instanceof QueryProcessor))
            return null;

        ExecuteMessage exec = (ExecuteMessage) request;

        // Policy-neutral lookup: a normal getPrepared could trigger a system-table write (eviction) on
        // the loop. A miss means unprepared/evicted -> normal path re-prepares.
        QueryHandler.Prepared prepared = QueryProcessor.getPreparedNoTouch(exec.statementId);
        if (prepared == null)
            return null;

        if (!(prepared.statement instanceof SelectStatement))
            return null;

        // The metadata-snapshot-invariant part of the predicate is memoized per statement; only the
        // runtime-mutable gates and the per-key work below are re-evaluated each request.
        Plan plan = PLANS.get((SelectStatement) prepared.statement, InlineRequests::computePlan);
        if (!plan.routable)
            return null;

        // Runtime-mutable, so NOT memoized. Denylist gates are JMX-settable; a miss does a synchronous
        // distributed read, which must not run on an event loop.
        if (DatabaseDescriptor.getPartitionDenylistEnabled() && DatabaseDescriptor.getDenylistReadsEnabled())
            return null;
        // Replication is set by ALTER KEYSPACE, which has NO prepared-statement invalidation, so re-read the
        // strategy every request. getReplicationStrategy() reads it off the live keyspace metadata (the
        // Keyspace object is stable), so the cached reference still sees the change.
        ConsistencyLevel cl = exec.options.getConsistency();
        boolean quorum = QUORUM_INLINE_READS && (cl == ConsistencyLevel.QUORUM || cl == ConsistencyLevel.LOCAL_QUORUM);
        if (quorum)
        {
            // Transient replicas can make the read wait for more replicas synchronously
            if (plan.keyspace.getReplicationStrategy().hasTransientReplicas())
                return null;
        }
        else if (cl != ConsistencyLevel.ONE && cl != ConsistencyLevel.LOCAL_ONE)
        {
            // Otherwise allow only reads this node can serve alone
            return null;
        }

        List<ByteBuffer> values = exec.options.getValues();
        int idx = plan.pkIndex;
        if (idx < 0 || idx >= values.size())
            return null;
        ByteBuffer keyBytes = values.get(idx);
        if (keyBytes == null || keyBytes == ByteBufferUtil.UNSET_BYTE_BUFFER)
            return null;

        DecoratedKey key = plan.metadata.partitioner.decorateKey(keyBytes);
        // The read executor pins these reads to the local replica (AbstractReadExecutor.getReadExecutor)
        if (!quorum && !isLocalFullReplica(plan.keyspace, key))
            return null;
        if (!authorizationIsCached(request, plan.metadata, Permission.SELECT))
            return null;
        return quorum ? InlineRead.QUORUM : InlineRead.LOCAL;
    }

    /**
     * True if authorizing {@code permission} on {@code table} for {@code request}'s client reads no auth table: each
     * role and permission its checks look up is cached. A miss loads synchronously, at the auth read consistency level.
     */
    private static boolean authorizationIsCached(Message.Request request, TableMetadata table, Permission permission)
    {
        // CIDR checks have caches of their own, not looked up here
        if (DatabaseDescriptor.getCIDRAuthorizer().requireAuthorization())
            return false;
        boolean data = DatabaseDescriptor.getAuthorizer().requireAuthorization();
        boolean network = DatabaseDescriptor.getNetworkAuthorizer().requireAuthorization();
        if (!data && !network)
            return true;
        if (!(request.connection() instanceof ServerConnection))
            return false;

        AuthenticatedUser user = ((ServerConnection) request.connection()).getClientState().getUser();
        // Not logged in: refused at once, reading nothing
        if (user == null)
            return true;
        if (network && !AuthenticatedUser.networkPermissionsCache.isCached(user.getPrimaryRole()))
            return false;
        if (!data)
            return true;
        // A view is authorized against its base table, not looked up here
        if (table.isView())
            return false;
        // Superuser status, which every data permission check asks
        if (DatabaseDescriptor.isAuthenticationRequired() && !user.isAnonymous() && !Roles.cache.isCached(user.getPrimaryRole()))
            return false;
        // As ClientState walks the chain: each level is looked up until one grants the permission
        List<? extends IResource> chain = Resources.chain(table.resource);
        if (DatabaseDescriptor.getAuthFromRoot())
            chain = Lists.reverse(chain);
        for (IResource resource : chain)
        {
            Set<Permission> granted = AuthenticatedUser.permissionsCache.getIfCached(Pair.create(user, resource));
            if (granted == null)
                return false;
            if (granted.contains(permission))
                return true;
        }
        // Refused, reading nothing more
        return true;
    }

    private static boolean isLocalFullReplica(Keyspace keyspace, DecoratedKey key)
    {
        Replica self = ClusterMetadata.current().placements.get(keyspace.getMetadata().params.replication)
                                      .reads.forToken(key.getToken()).get().selfIfPresent();
        return self != null && self.isFull();
    }

    /**
     * The invariant portion of the predicate: the checks that depend only on the statement's frozen
     * {@link TableMetadata} snapshot and fixed CQL shape, memoized in {@link #PLANS}. A single partition named by one
     * bound single-column key, read without range, IN, token, index or filtering restrictions (each can touch more
     * than one partition, or run arbitrary index work on the event loop). The resolved {@link Keyspace} is captured
     * so the per-request replication checks skip the keyspace lookup. Runs inside {@link #isInlineRead}'s
     * try/catch; Caffeine does not cache a thrown exception.
     */
    private static Plan computePlan(SelectStatement stmt)
    {
        // getPartitionKeyBindVariableIndexes returns one index per PK component only when every component is a
        // bind marker, so length == 1 means a single-column PK given by exactly one bound value (the whole key).
        short[] pkIndexes = stmt.getPartitionKeyBindVariableIndexes();
        if (pkIndexes == null || pkIndexes.length != 1)
            return Plan.NOT_ROUTABLE;

        TableMetadata metadata = stmt.table;
        StatementRestrictions restrictions = stmt.getRestrictions();
        if (restrictions.isKeyRange() || restrictions.keyIsInRelation() || restrictions.isPartitionKeyRestrictionsOnToken()
            || restrictions.usesSecondaryIndexing() || restrictions.needFiltering(metadata))
            return Plan.NOT_ROUTABLE;
        if (metadata.isVirtual() || SchemaConstants.isLocalSystemKeyspace(metadata.keyspace))
            return Plan.NOT_ROUTABLE;

        Keyspace keyspace = Schema.instance.getKeyspaceInstance(metadata.keyspace);
        if (keyspace == null)
            return Plan.NOT_ROUTABLE;

        // An aggregate reads every page synchronously
        if (stmt.hasAggregation() || !allNative(stmt.getFunctions()))
            return Plan.NOT_ROUTABLE;

        return new Plan(pkIndexes[0], metadata, keyspace);
    }

    /** A user-defined function may wait on its own executor, which would park the event loop. */
    private static boolean allNative(Iterable<Function> functions)
    {
        for (Function function : functions)
        {
            if (!function.isNative())
                return false;
        }
        return true;
    }

    private enum InlineRead { LOCAL, QUORUM }

    /**
     * Memoized invariant verdict for a prepared statement (see {@link #computePlan}). Holds no reference to
     * the statement (the {@link #PLANS} key), so weak-key collection is not defeated. The runtime-mutable
     * predicates (denylist config, transient replication) are deliberately absent — {@code resolve}
     * re-reads them live.
     */
    private static final class Plan
    {
        static final Plan NOT_ROUTABLE = new Plan();

        final boolean routable;
        final int pkIndex;                // bind index of the single-column partition key (valid iff routable)
        final TableMetadata metadata;     // the statement's frozen snapshot
        final Keyspace keyspace;          // resolved once; its live strategy is re-read per request

        private Plan()
        {
            this.routable = false;
            this.pkIndex = -1;
            this.metadata = null;
            this.keyspace = null;
        }

        Plan(int pkIndex, TableMetadata metadata, Keyspace keyspace)
        {
            this.routable = true;
            this.pkIndex = pkIndex;
            this.metadata = metadata;
            this.keyspace = keyspace;
        }
    }
}
