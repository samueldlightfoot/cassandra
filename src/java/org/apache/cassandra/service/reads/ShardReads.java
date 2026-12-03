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

package org.apache.cassandra.service.reads;

import java.util.OptionalInt;
import java.util.concurrent.RejectedExecutionException;

import com.codahale.metrics.Counter;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import org.apache.cassandra.cache.ChunkCache;
import org.apache.cassandra.concurrent.ShardExecutors;
import org.apache.cassandra.concurrent.Stage;
import org.apache.cassandra.config.Config.DiskAccessMode;
import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.db.ColumnFamilyStore;
import org.apache.cassandra.db.MutationShardRouting;
import org.apache.cassandra.db.ReadCommand;
import org.apache.cassandra.db.SinglePartitionReadCommand;
import org.apache.cassandra.io.util.ReadWouldBlockException;
import org.apache.cassandra.metrics.ClientMetrics;
import org.apache.cassandra.metrics.DefaultNameFactory;
import org.apache.cassandra.schema.SchemaConstants;
import org.apache.cassandra.schema.TableMetadata;
import org.apache.cassandra.transport.CqlShardRouter;

import io.netty.util.concurrent.FastThreadLocal;

import static org.apache.cassandra.config.CassandraRelevantProperties.ASYNC_COORDINATOR_READS;
import static org.apache.cassandra.config.CassandraRelevantProperties.CQL_READ_ROUTING;
import static org.apache.cassandra.config.CassandraRelevantProperties.CQL_READ_ROUTING_MAX_QUEUE;
import static org.apache.cassandra.config.CassandraRelevantProperties.SUSPENDABLE_READS;
import static org.apache.cassandra.metrics.CassandraMetricsRegistry.Metrics;

/**
 * Read-path sharding: run a routable single-partition read's local portion on the executor that owns its
 * shard — the core that owns that partition's memtable/sstable data — instead of the shared {@code Stage.READ}
 * pool, so the read's CPU work (deserialize/merge/decompress/iterate) stays on one core's cache.
 *
 * <p>Only the <em>local</em> read moves. The coordinator still contacts every replica in
 * {@code AbstractReadExecutor.makeRequests} and still does digest comparison and read-repair on its own
 * thread, so routing the local read is correct at any consistency level and RF — a declined route simply runs
 * on {@code Stage.READ} exactly as before. This is why, unlike the write path, no CL gate is needed.
 *
 * <p>The gate excludes anything whose local read must not run on a shard thread: a read issued while already
 * on a shard thread (a routed write coordinate can run a synchronous auth read here — submitting it back to
 * its own executor would self-stall), local-system tables (their {@code ShardBoundaries.NONE} maps every key
 * to shard 0), and secondary-index reads (the index searcher is arbitrary/long work). The shard executors are
 * shut down before {@code Stage.READ}, so a submit racing the drain falls back rather than throwing.
 */
public final class ShardReads
{
    private static final Logger logger = LoggerFactory.getLogger(ShardReads.class);
    private static final DefaultNameFactory FACTORY = new DefaultNameFactory(ClientMetrics.TYPE_NAME);

    /** This flag AND mutation shard routing (the shard executors only exist when that is on). Read once at
     *  startup — a mid-run flip would create mixed routed/unrouted windows. */
    public static final boolean ENABLED = CQL_READ_ROUTING.getBoolean() && MutationShardRouting.ROUTING_ENABLED;

    /** Shed a read back to {@code Stage.READ} once its owning shard has this many queued reads; 0 disables. */
    private static final int MAX_QUEUE = CQL_READ_ROUTING_MAX_QUEUE.getInt();

    /** Local reads run on their owning shard executor. */
    private static final Counter routed = Metrics.counter(FACTORY.createMetricName("ShardLocalReadRouted"));
    /** Local reads left on {@code Stage.READ}: not a routable single-partition read, or a drain-window race. */
    private static final Counter fallbacks = Metrics.counter(FACTORY.createMetricName("ShardLocalReadFallbacks"));

    /** Local reads run inline because the coordinator was already on the owning shard (ingress read routing). */
    private static final Counter ownerInline = Metrics.counter(FACTORY.createMetricName("ShardLocalReadOwnerInline"));

    /** Inline reads whose plan could not be narrowed to the local replica, so the event loop may wait on the
     *  network. The read predicate makes this impossible; it must stay 0. */
    private static final Counter inlineNotLocal = Metrics.counter(FACTORY.createMetricName("CqlInlineReadNotLocal"));

    /** Inline local reads sent straight to {@code Stage.READ}: their table's inline reads mostly give up. */
    private static final Counter inlineSkipped = Metrics.counter(FACTORY.createMetricName("CqlInlineReadsSkipped"));

    /** Set while an inline read (see {@link #runInline}) runs on this thread. */
    private static final FastThreadLocal<Boolean> INLINE = new FastThreadLocal<Boolean>()
    {
        @Override
        protected Boolean initialValue()
        {
            return false;
        }
    };

    private ShardReads() {}

    /** Whether inline reads refuse to block on storage. Resolved on the first inline read, when config is loaded. */
    private static final class Suspendable
    {
        // Without async coordinator reads, the event loop would wait synchronously for the redone read; without
        // the chunk cache, nothing on disk could ever be read inline.
        static final boolean ACTIVE = ReadWouldBlockException.ENABLED
                                      && ASYNC_COORDINATOR_READS.getBoolean()
                                      && ChunkCache.instance != null;

        static
        {
            if (ReadWouldBlockException.ENABLED)
            {
                if (ACTIVE && (DatabaseDescriptor.getDiskAccessMode() == DiskAccessMode.mmap
                               || DatabaseDescriptor.getIndexAccessMode() == DiskAccessMode.mmap))
                    logger.warn("Inline reads give up the event loop on any mmapped sstable file (disk_access_mode {}, " +
                                "index {}): such reads always move to the read pool. Use disk_access_mode: standard.",
                                DatabaseDescriptor.getDiskAccessMode(), DatabaseDescriptor.getIndexAccessMode());
                else if (ACTIVE)
                    logger.info("Inline reads give up the event loop instead of blocking on storage");
                else
                    logger.warn("{} is set but inactive: it needs {} and the chunk cache",
                                SUSPENDABLE_READS.getKey(), ASYNC_COORDINATOR_READS.getKey());
            }
        }
    }

    /** Run {@code request} here, marking the thread so its local read also runs here ({@link #runOnOwner}). */
    public static void runInline(Runnable request)
    {
        INLINE.set(true);
        try
        {
            request.run();
        }
        finally
        {
            INLINE.set(false);
        }
    }

    /** @return true while this thread runs an inline read ({@link #runInline}). */
    public static boolean isInline()
    {
        return CqlShardRouter.INLINE_READS && INLINE.get();
    }

    public static void markInlineNotLocal()
    {
        inlineNotLocal.inc();
    }

    public static long routedCount() { return routed.getCount(); }
    public static long fallbackCount() { return fallbacks.getCount(); }
    public static long ownerInlineCount() { return ownerInline.getCount(); }
    public static long inlineNotLocalCount() { return inlineNotLocal.getCount(); }
    public static long inlineSkippedCount() { return inlineSkipped.getCount(); }

    /**
     * Try to run {@code localRead} on the executor owning {@code command}'s shard.
     *
     * @return true if it was submitted to a shard executor (the caller does nothing further); false if the
     *         caller must run it on {@code Stage.READ} as before. Never throws.
     */
    public static boolean submitLocalRead(ReadCommand command, Runnable localRead)
    {
        if (!ENABLED)
            return fallback();

        ShardExecutors shards = ShardExecutors.instance();
        if (shards == null)
            return fallback();

        // A read issued from a shard thread (e.g. an expired-auth checkAccess on a routed write coordinate)
        // must not route: submitting its local portion back to the same executor while that thread blocks
        // awaiting it would stall the shard until the read times out and is dropped with no callback. Reads
        // issued from NTR threads are cycle-free (NTR waits on the shard; the shard waits only on disk).
        if (ShardExecutors.isShardThread())
            return fallback();

        if (!(command instanceof SinglePartitionReadCommand))
            return fallback();
        SinglePartitionReadCommand read = (SinglePartitionReadCommand) command;

        TableMetadata metadata = read.metadata();
        // Local-system tables use ShardBoundaries.NONE, so shardForKey returns 0 for every key — routing them
        // would serialize all driver control-plane reads onto shard 0.
        if (SchemaConstants.isLocalSystemKeyspace(metadata.keyspace))
            return fallback();
        // A secondary-index read runs the index searcher (arbitrary, potentially long) on the shard thread.
        if (read.indexQueryPlan() != null)
            return fallback();

        OptionalInt shard = MutationShardRouting.shardForKey(metadata, read.partitionKey());
        if (shard.isEmpty())
            return fallback();

        // Shard executors are single-threaded with an unbounded queue: a backed-up shard would otherwise grow
        // the queue into multi-second latency and expired-read drops. Shed to Stage.READ (which load-balances
        // across its pool) once the owning shard is deep, so overload degrades gracefully instead of collapsing.
        if (MAX_QUEUE > 0 && shards.pendingTasks(shard.getAsInt()) >= MAX_QUEUE)
            return fallback();

        try
        {
            shards.execute(shard.getAsInt(), localRead);
        }
        catch (RejectedExecutionException e)
        {
            // Drain window: the shard executors are terminating while Stage.READ is still up.
            return fallback();
        }
        routed.inc();
        return true;
    }

    /**
     * Run {@code localRead} inline if the calling thread is the shard executor that owns {@code command}'s
     * partition — the case where ingress read routing already put the whole read on the owner. Handing it to
     * {@code Stage.READ} instead could queue it and park the shard thread waiting for its own read.
     *
     * @return true if the read ran here; false if the caller must dispatch it. Never throws for routing reasons.
     */
    public static boolean runOnOwner(ReadCommand command, Runnable localRead)
    {
        // An inline read must not hand its local read to Stage.READ: it could queue there while the event loop
        // that owns this request blocks waiting for it.
        if (isInline())
        {
            if (Suspendable.ACTIVE)
            {
                ColumnFamilyStore cfs = ColumnFamilyStore.getIfExists(command.metadata());
                InlineReadHitRate hits = cfs == null ? null : cfs.inlineReadHitRate;
                if (hits != null && !hits.shouldAttempt())
                {
                    // execute, not maybeExecuteImmediately, which could run it right here
                    Stage.READ.execute(localRead);
                    inlineSkipped.inc();
                    return true;
                }
                // A read that would wait for storage gives up the event loop and is redone on Stage.READ.
                ReadWouldBlockException.enterScope();
                try
                {
                    localRead.run();
                    if (hits != null)
                        hits.record(!ReadWouldBlockException.gaveUp());
                }
                finally
                {
                    ReadWouldBlockException.exitScope();
                }
            }
            else
            {
                localRead.run();
            }
            ownerInline.inc();
            return true;
        }
        if (!CqlShardRouter.READS_ENABLED || !ShardExecutors.isShardThread())
            return false;
        if (!(command instanceof SinglePartitionReadCommand))
            return false;
        SinglePartitionReadCommand read = (SinglePartitionReadCommand) command;
        if (read.indexQueryPlan() != null)
            return false;

        OptionalInt shard = MutationShardRouting.shardForKey(read.metadata(), read.partitionKey());
        if (shard.isEmpty() || !ShardExecutors.currentThreadIsOwnerOf(shard.getAsInt()))
            return false;

        localRead.run();
        ownerInline.inc();
        return true;
    }

    private static boolean fallback()
    {
        fallbacks.inc();
        return false;
    }
}
