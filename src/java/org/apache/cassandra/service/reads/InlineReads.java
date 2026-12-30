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

import com.codahale.metrics.Counter;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import org.apache.cassandra.concurrent.ExecutionFailure;
import org.apache.cassandra.concurrent.Stage;
import org.apache.cassandra.db.ColumnFamilyStore;
import org.apache.cassandra.db.ReadCommand;
import org.apache.cassandra.io.util.ReadWouldBlockException;
import org.apache.cassandra.metrics.ClientMetrics;
import org.apache.cassandra.metrics.DefaultNameFactory;
import org.apache.cassandra.transport.InlineRequests;

import io.netty.util.concurrent.FastThreadLocal;

import static org.apache.cassandra.config.CassandraRelevantProperties.ASYNC_COORDINATOR_READS;
import static org.apache.cassandra.config.CassandraRelevantProperties.CQL_ASYNC_REQUESTS;
import static org.apache.cassandra.config.CassandraRelevantProperties.SUSPENDABLE_READS;
import static org.apache.cassandra.metrics.CassandraMetricsRegistry.Metrics;

/**
 * Inline reads: a read the native-transport loop runs to completion ({@link #runInline}) also runs its local read
 * on that loop ({@link #runOnOwner}), optionally giving up the loop instead of blocking on storage.
 */
public final class InlineReads
{
    private static final Logger logger = LoggerFactory.getLogger(InlineReads.class);
    private static final DefaultNameFactory FACTORY = new DefaultNameFactory(ClientMetrics.TYPE_NAME);

    /** Local reads run inline on the event loop running an inline read. */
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

    private InlineReads() {}

    /** Whether inline reads refuse to block on storage. Resolved on the first inline read, when config is loaded. */
    private static final class Suspendable
    {
        // Without async coordinator reads, the event loop would wait synchronously for the redone read. The chunk
        // cache is not required: without it (the default) sstable reads give up, or read the page cache with NOWAIT.
        static final boolean ACTIVE = ReadWouldBlockException.ENABLED
                                      && ASYNC_COORDINATOR_READS.getBoolean()
                                      && CQL_ASYNC_REQUESTS.getBoolean();

        static
        {
            if (ReadWouldBlockException.ENABLED)
            {
                if (ACTIVE)
                    logger.info("Inline reads give up the event loop instead of blocking on storage");
                else
                    logger.warn("{} is set but inactive: it needs {}",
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
        return InlineRequests.INLINE_READS && INLINE.get();
    }

    public static void markInlineNotLocal()
    {
        inlineNotLocal.inc();
    }

    public static long ownerInlineCount() { return ownerInline.getCount(); }
    public static long inlineNotLocalCount() { return inlineNotLocal.getCount(); }
    public static long inlineSkippedCount() { return inlineSkipped.getCount(); }

    /**
     * Run {@code localRead} on this thread if it is running an inline read ({@link #isInline}).
     *
     * @return true if the read ran (or was handed off) here; false if the caller must dispatch it.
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
                    if (runCatching(localRead) && hits != null)
                        hits.record(!ReadWouldBlockException.gaveUp());
                }
                finally
                {
                    ReadWouldBlockException.exitScope();
                }
            }
            else
            {
                runCatching(localRead);
            }
            ownerInline.inc();
            return true;
        }
        return false;
    }

    /**
     * A local read that throws has already failed its replica on the handler, so the other replicas can still answer;
     * letting the throw unwind here would fail the whole client read. Handled as a {@link Stage#READ} worker would.
     */
    private static boolean runCatching(Runnable localRead)
    {
        try
        {
            localRead.run();
            return true;
        }
        catch (Throwable t)
        {
            ExecutionFailure.handle(t);
            return false;
        }
    }
}
