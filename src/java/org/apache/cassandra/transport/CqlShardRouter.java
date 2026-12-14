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
import java.util.OptionalInt;
import java.util.concurrent.TimeUnit;

import com.codahale.metrics.Counter;
import com.github.benmanes.caffeine.cache.Cache;
import com.github.benmanes.caffeine.cache.Caffeine;
import com.google.common.annotations.VisibleForTesting;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import org.apache.cassandra.config.Config;
import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.cql3.CQLStatement;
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
import org.apache.cassandra.db.MutationShardRouting;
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

import static org.apache.cassandra.config.CassandraRelevantProperties.ASYNC_COORDINATOR_READS;
import static org.apache.cassandra.config.CassandraRelevantProperties.CQL_INGRESS_READ_ROUTING;
import static org.apache.cassandra.config.CassandraRelevantProperties.CQL_INGRESS_ROUTING;
import static org.apache.cassandra.config.CassandraRelevantProperties.CQL_INLINE_READS;
import static org.apache.cassandra.config.CassandraRelevantProperties.CQL_INLINE_WRITES;
import static org.apache.cassandra.config.CassandraRelevantProperties.CQL_INTERNODE_LOOP_CONNECTIONS;
import static org.apache.cassandra.config.CassandraRelevantProperties.CQL_QUORUM_INLINE_READS;
import static org.apache.cassandra.config.CassandraRelevantProperties.CQL_REPLICA_WRITES_ON_LOOP;
import static org.apache.cassandra.config.CassandraRelevantProperties.CQL_WRITE_RESPONSES_ON_LOOP;
import static org.apache.cassandra.metrics.CassandraMetricsRegistry.Metrics;

/**
 * CQL ingress routing: on the native-transport event loop, decide whether a prepared single-partition
 * write may run its coordinate on the owning shard thread instead of the shared Native-Transport-Requests
 * (NTR) pool. Routing here deletes the loop&rarr;NTR handoff for the request, and — with the owner-inline
 * bypass in {@code StorageProxy.performLocally} — lets the coordinator's local apply run inline on the
 * owner, so coordinate and apply share one thread.
 *
 * <p>This runs on the netty loop, where an escaping throw would close the connection. Every path is
 * therefore wrapped: any failure (including the {@code OptionsWithNames} assertion on named-value
 * requests) returns empty, and the caller submits to the NTR pool exactly as before. Correctness never
 * depends on this decision — the apply's shard is re-decided authoritatively by
 * {@link MutationShardRouting#route} on the shard thread; this only places coordinate on the likely owner.
 *
 * <p>The predicate excludes everything whose <em>coordinate</em> would block or misbehave on a shard
 * thread, because coordinate runs there before the authoritative apply check: non-prepared /
 * non-{@link ModificationStatement} / LWT / batch (wrong path or paxos), counters (locked
 * read-modify-write), triggers (arbitrary user code inline), the partition denylist when its write gate is
 * on (a synchronous distributed read on a miss), and transient-replication keyspaces (the additional-write
 * await can park). Apply-time hazards (views, CDC, legacy 2i) are left to {@code performLocally}'s check,
 * which routes those applies off-shard.
 *
 * <p>Reads ({@link #READS_ENABLED}): a prepared single-partition {@link SelectStatement} routes the same way, so
 * coordinate, local read and response all run on the owning shard and the local read runs inline there
 * ({@code ShardReads.runOnOwner}). The read path is synchronous, so a routed read must never wait on another
 * node: only RF=1 keyspaces at CL ONE/LOCAL_ONE route, and key-range, IN, token, index and filtering queries
 * fall back. This is an experiment for single-node locality measurement, not RF=3-safe.
 *
 * <p>Inline reads ({@link #INLINE_READS}) take the same read shapes at CL ONE/LOCAL_ONE when this node is a full
 * replica of the key, at any RF: the read executor then contacts only the local replica, so the event loop
 * running it never waits on another node.
 *
 * <p>With {@link #QUORUM_INLINE_READS}, QUORUM and LOCAL_QUORUM reads of those shapes run inline too. The event loop
 * does not wait for replicas: the read sends its requests and returns, and the replies resume it on the same loop.
 *
 * <p>Inline writes ({@link #INLINE_WRITES}) coordinate a plain single-partition write on the event loop that decoded
 * it. Its exclusions depend on the live schema, so they are checked for every request, never memoized.
 *
 * <p>Skeleton scope: single-column partition keys only. A composite key needs {@code CompositeType}
 * assembly from the bound components; until that is built such writes fall back (correct, unoptimized).
 */
public final class CqlShardRouter
{
    private static final Logger logger = LoggerFactory.getLogger(CqlShardRouter.class);
    private static final NoSpamLogger noSpamLogger = NoSpamLogger.getLogger(logger, 1, TimeUnit.MINUTES);
    // Counters live under the native-transport "Client" metric group (a statically-registered group),
    // mirroring the internode sibling which registers under "Messaging"; a bespoke group would need
    // registering in CassandraMetricsRegistry.metricGroups or the counter registration throws.
    private static final DefaultNameFactory FACTORY = new DefaultNameFactory(ClientMetrics.TYPE_NAME);

    /** Write gate: this flag AND mutation shard routing (its flag + a periodic commitlog). Read once at
     *  startup — a mid-run flip would create mixed routed/unrouted windows. */
    public static final boolean WRITES_ENABLED =
        CQL_INGRESS_ROUTING.getBoolean() && MutationShardRouting.ROUTING_ENABLED;

    /** Read gate: as {@link #WRITES_ENABLED}, for single-partition reads. */
    public static final boolean READS_ENABLED =
        CQL_INGRESS_READ_ROUTING.getBoolean() && MutationShardRouting.ROUTING_ENABLED;

    public static final boolean ENABLED = WRITES_ENABLED || READS_ENABLED;

    /** Run a routable read to completion on the event loop that decoded it ({@link #isInlineRead}). Independent of
     *  shard routing. Read once at startup. */
    public static final boolean INLINE_READS = CQL_INLINE_READS.getBoolean();

    /** {@link #INLINE_READS} at QUORUM and LOCAL_QUORUM, which needs the coordinator to wait without blocking. Read
     *  once at startup. */
    public static final boolean QUORUM_INLINE_READS =
        INLINE_READS && CQL_QUORUM_INLINE_READS.getBoolean() && ASYNC_COORDINATOR_READS.getBoolean();

    /** Coordinate an eligible write on the event loop that decoded it ({@link #isInlineWrite}). Its local apply needs
     *  the write scope of replica writes on loops; its sends, the loop connections; its acknowledgements, the request's
     *  loop. Shard routing would apply elsewhere. Read from the properties, not ResponseLoopRouter's constant, whose
     *  initialization reads this class. Read once at startup. */
    public static final boolean INLINE_WRITES = CQL_INLINE_WRITES.getBoolean()
                                                && CQL_WRITE_RESPONSES_ON_LOOP.getBoolean()
                                                && CQL_INTERNODE_LOOP_CONNECTIONS.getBoolean()
                                                && CQL_REPLICA_WRITES_ON_LOOP.getBoolean()
                                                && !MutationShardRouting.ROUTING_ENABLED;

    static
    {
        if (CQL_INLINE_WRITES.getBoolean() && !INLINE_WRITES)
            logger.warn("{} is set but inactive: it needs {}, {} and {}, and no mutation shard routing",
                        CQL_INLINE_WRITES.getKey(), CQL_WRITE_RESPONSES_ON_LOOP.getKey(),
                        CQL_INTERNODE_LOOP_CONNECTIONS.getKey(), CQL_REPLICA_WRITES_ON_LOOP.getKey());
    }

    /** Requests whose coordinate was routed to a shard executor at native ingress. */
    private static final Counter routed = Metrics.counter(FACTORY.createMetricName("CqlIngressRouted"));
    /** Requests left on the NTR pool: not an allowlisted single-partition write, unprepared, or an error. */
    private static final Counter fallbacks = Metrics.counter(FACTORY.createMetricName("CqlIngressFallbacks"));
    /** Reads run inline on the event loop that decoded them. */
    private static final Counter inlineReads = Metrics.counter(FACTORY.createMetricName("CqlInlineReads"));
    /** The subset of {@link #inlineReads} at QUORUM or LOCAL_QUORUM. */
    private static final Counter quorumInlineReads = Metrics.counter(FACTORY.createMetricName("CqlQuorumInlineReads"));
    /** The subset of {@link #routed} that were reads. */
    private static final Counter readsRouted = Metrics.counter(FACTORY.createMetricName("CqlIngressReadRouted"));
    /** Writes coordinated on the event loop that decoded them. */
    private static final Counter inlineWrites = Metrics.counter(FACTORY.createMetricName("CqlInlineWrites"));
    /** Writes left on the request pool: ineligible when decoded, or when coordinated with the mutation in hand. */
    private static final Counter inlineWriteFallbacks = Metrics.counter(FACTORY.createMetricName("CqlInlineWriteFallbacks"));
    /** Inline writes whose local apply would have waited, so it was redone on {@code Stage.MUTATION}. */
    private static final Counter inlineWriteLocalGiveUps = Metrics.counter(FACTORY.createMetricName("CqlInlineWriteLocalGiveUps"));

    // The invariant part of the predicate (everything derived from the statement's frozen metadata snapshot
    // and fixed CQL shape) is the per-write CPU cost — two isLocalSystemKeyspace scans and a keyspace lookup.
    // Memoize it per statement. Weak keys: the entry is collected once the statement is GC'd after the
    // prepared-statement cache evicts it, and any table schema change re-prepares to a NEW statement object,
    // so a stale metadata snapshot can never be served. The value never references the statement key.
    private static final Cache<CQLStatement, Plan> PLANS = Caffeine.newBuilder().weakKeys().build();

    private CqlShardRouter() {}

    public static long routedCount() { return routed.getCount(); }
    public static long fallbackCount() { return fallbacks.getCount(); }
    public static long readRoutedCount() { return readsRouted.getCount(); }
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
     * @return the shard to run {@code request}'s coordinate on (its coordinator-local apply then runs
     *         inline there), or empty to take the normal NTR-pool path. Never throws.
     */
    public static OptionalInt routeShard(Message.Request request)
    {
        if (!ENABLED)
            return OptionalInt.empty();

        try
        {
            Target target = resolve(request, WRITES_ENABLED, READS_ENABLED, false);
            if (target == null)
                return fallback();

            OptionalInt shard = MutationShardRouting.shardForKey(target.plan.metadata, target.key);
            if (shard.isEmpty())
                return fallback();

            routed.inc();
            if (target.isRead)
                readsRouted.inc();
            return shard;
        }
        catch (Throwable t)
        {
            // On the netty loop a throw would close the connection; routing is only an optimization, so any
            // failure (incl. the OptionsWithNames named-value assertion) falls back to the NTR pool.
            noSpamLogger.warn("CQL ingress routing failed; falling back to the NTR pool", t);
            return fallback();
        }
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
            Target target = resolve(request, false, true, true);
            if (target == null)
                return false;
            inlineReads.inc();
            if (target.quorum)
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
            if (!(request instanceof ExecuteMessage))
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
            if (NativeLoops.currentIndex() < 0 || !mayWriteOnLoop((ModificationStatement) prepared.statement, exec.options.getConsistency()))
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
     * several partitions; a denylist miss reads synchronously; transient replicas may wait to write more replicas.
     */
    @VisibleForTesting
    public static boolean mayWriteOnLoop(ModificationStatement stmt, ConsistencyLevel cl)
    {
        if (!isInlineWriteLevel(cl) || stmt.hasConditions() || stmt.isCounter() || stmt.requiresRead() || stmt.isVirtual()
            || stmt.getRestrictions().keyIsInRelation() || writeDenylistActive())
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
     * The routable target of {@code request}: a prepared single-partition write (if {@code writes}) or read (if
     * {@code reads}) passing every gate, with its decoded partition key; null otherwise. May throw (e.g. the
     * OptionsWithNames named-value assertion) — callers on the netty loop must catch.
     */
    private static Target resolve(Message.Request request, boolean writes, boolean reads, boolean inline)
    {
        if (!(request instanceof ExecuteMessage))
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

        CQLStatement stmt = prepared.statement;
        boolean isWrite = writes && stmt instanceof ModificationStatement;
        boolean isRead = reads && stmt instanceof SelectStatement;
        if (!isWrite && !isRead)
            return null;
        boolean quorum = false;

        // The metadata-snapshot-invariant part of the predicate is memoized per statement; only the
        // runtime-mutable gates and the per-key work below are re-evaluated each request.
        Plan plan = PLANS.get(stmt, CqlShardRouter::computePlan);
        if (!plan.routable)
            return null;

        // Runtime-mutable, so NOT memoized. Denylist gates are JMX-settable; a miss does a synchronous
        // distributed read, which must not run on a shard thread or event loop.
        if (DatabaseDescriptor.getPartitionDenylistEnabled()
            && (isWrite ? DatabaseDescriptor.getDenylistWritesEnabled() : DatabaseDescriptor.getDenylistReadsEnabled()))
            return null;
        // Replication is set by ALTER KEYSPACE, which has NO prepared-statement invalidation, so re-read the
        // strategy every request. getReplicationStrategy() reads it off the live keyspace metadata (the
        // Keyspace object is stable), so the cached reference still sees the change.
        if (isWrite)
        {
            // maybeTryAdditionalReplicas can park the shard.
            if (plan.keyspace.getReplicationStrategy().hasTransientReplicas())
                return null;
        }
        else
        {
            // The read path is synchronous: the executing thread blocks until every contacted replica answers.
            // Allow only reads this node can serve alone.
            ConsistencyLevel cl = exec.options.getConsistency();
            quorum = inline && QUORUM_INLINE_READS && (cl == ConsistencyLevel.QUORUM || cl == ConsistencyLevel.LOCAL_QUORUM);
            if (quorum)
            {
                // Transient replicas can make the read wait for more replicas synchronously
                if (!plan.quorumInline || plan.keyspace.getReplicationStrategy().hasTransientReplicas())
                    return null;
            }
            else
            {
                if (cl != ConsistencyLevel.ONE && cl != ConsistencyLevel.LOCAL_ONE)
                    return null;
                // Ingress routing runs the whole read on a shard thread, which the snitch could send to another node.
                // Inline reads are pinned to the local replica instead (AbstractReadExecutor.getReadExecutor).
                if (!inline && plan.keyspace.getReplicationStrategy().getReplicationFactor().allReplicas != 1)
                    return null;
            }
        }

        List<ByteBuffer> values = exec.options.getValues();
        int idx = plan.pkIndex;
        if (idx < 0 || idx >= values.size())
            return null;
        ByteBuffer keyBytes = values.get(idx);
        if (keyBytes == null || keyBytes == ByteBufferUtil.UNSET_BYTE_BUFFER)
            return null;

        DecoratedKey key = plan.metadata.partitioner.decorateKey(keyBytes);
        if (isRead && inline && !quorum && !isLocalFullReplica(plan.keyspace, key))
            return null;
        return new Target(plan, key, isRead, quorum);
    }

    private static boolean isLocalFullReplica(Keyspace keyspace, DecoratedKey key)
    {
        Replica self = ClusterMetadata.current().placements.get(keyspace.getMetadata().params.replication)
                                      .reads.forToken(key.getToken()).get().selfIfPresent();
        return self != null && self.isFull();
    }

    /**
     * The invariant portion of the predicate — the checks that depend only on the statement's frozen
     * {@link TableMetadata} snapshot and fixed CQL shape. Computed once per statement and memoized in
     * {@link #PLANS}. Coordinate-time hazards are excluded here because coordinate runs on the shard thread
     * before {@code performLocally}'s authoritative apply check: LWT (paxos path), a non-single-column or
     * partially-bound partition key, counters (locked read-modify-write), and triggers (arbitrary user code
     * inline). The resolved {@link Keyspace} is captured so the per-request transient-replica check skips the
     * keyspace lookup. Runs inside {@code routeShard}'s try/catch; Caffeine does not cache a thrown exception.
     */
    private static Plan computePlan(CQLStatement stmt)
    {
        return stmt instanceof SelectStatement ? computeReadPlan((SelectStatement) stmt)
                                               : computeWritePlan((ModificationStatement) stmt);
    }

    private static Plan computeWritePlan(ModificationStatement stmt)
    {
        if (stmt.hasConditions())                           // LWT -> paxos path, not the routed write path
            return Plan.NOT_ROUTABLE;

        // getPartitionKeyBindVariableIndexes returns one index per PK component only when every component is a
        // bind marker, so length == 1 means a single-column PK given by exactly one bound value (the whole key).
        short[] pkIndexes = stmt.getPartitionKeyBindVariableIndexes();
        if (pkIndexes == null || pkIndexes.length != 1)
            return Plan.NOT_ROUTABLE;

        TableMetadata metadata = stmt.metadata();
        if (metadata.isCounter())                           // read-modify-write under a Striped lock
            return Plan.NOT_ROUTABLE;
        if (!metadata.triggers.isEmpty())                   // arbitrary user code inline in coordinate
            return Plan.NOT_ROUTABLE;
        if (SchemaConstants.isLocalSystemKeyspace(metadata.keyspace))
            return Plan.NOT_ROUTABLE;

        Keyspace keyspace = Schema.instance.getKeyspaceInstance(metadata.keyspace);
        if (keyspace == null)
            return Plan.NOT_ROUTABLE;

        return new Plan(pkIndexes[0], metadata, keyspace, false);
    }

    /**
     * As {@link #computeWritePlan}, for reads: a single partition named by one bound single-column key, read
     * without range, IN, token, index or filtering restrictions (each can touch more than the one partition the
     * shard owns, or run arbitrary index work on the shard thread).
     */
    private static Plan computeReadPlan(SelectStatement stmt)
    {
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

        return new Plan(pkIndexes[0], metadata, keyspace, isQuorumInline(stmt));
    }

    /**
     * Whether a QUORUM read of {@code stmt} can wait without blocking. A paged aggregate reads every page
     * synchronously, and a non-native function can wait on its own executor; either would park the event loop.
     */
    private static boolean isQuorumInline(SelectStatement stmt)
    {
        if (stmt.hasAggregation())
            return false;
        for (Function function : stmt.getFunctions())
        {
            if (!function.isNative())
                return false;
        }
        return true;
    }

    private static OptionalInt fallback()
    {
        fallbacks.inc();
        return OptionalInt.empty();
    }

    private static final class Target
    {
        final Plan plan;
        final DecoratedKey key;
        final boolean isRead;
        final boolean quorum;

        Target(Plan plan, DecoratedKey key, boolean isRead, boolean quorum)
        {
            this.plan = plan;
            this.key = key;
            this.isRead = isRead;
            this.quorum = quorum;
        }
    }

    /**
     * Memoized invariant verdict for a prepared statement (see {@link #computePlan}). Holds no reference to
     * the statement (the {@link #PLANS} key), so weak-key collection is not defeated. The runtime-mutable
     * predicates (denylist config, transient replication) are deliberately absent — {@code routeShard}
     * re-reads them live.
     */
    private static final class Plan
    {
        static final Plan NOT_ROUTABLE = new Plan();

        final boolean routable;
        final int pkIndex;                // bind index of the single-column partition key (valid iff routable)
        final TableMetadata metadata;     // the statement's frozen snapshot
        final Keyspace keyspace;          // resolved once; its live strategy is re-read per request
        final boolean quorumInline;       // reads only: may run inline at QUORUM (see isQuorumInline)

        private Plan()
        {
            this.routable = false;
            this.pkIndex = -1;
            this.metadata = null;
            this.keyspace = null;
            this.quorumInline = false;
        }

        Plan(int pkIndex, TableMetadata metadata, Keyspace keyspace, boolean quorumInline)
        {
            this.routable = true;
            this.pkIndex = pkIndex;
            this.metadata = metadata;
            this.keyspace = keyspace;
            this.quorumInline = quorumInline;
        }
    }
}
