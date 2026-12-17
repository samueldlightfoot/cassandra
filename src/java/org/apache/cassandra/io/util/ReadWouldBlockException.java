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

package org.apache.cassandra.io.util;

import com.codahale.metrics.Counter;
import com.google.common.annotations.VisibleForTesting;

import org.apache.cassandra.metrics.ClientMetrics;
import org.apache.cassandra.metrics.DefaultNameFactory;

import io.netty.util.concurrent.FastThreadLocal;

import static org.apache.cassandra.config.CassandraRelevantProperties.SUSPENDABLE_READS;
import static org.apache.cassandra.config.CassandraRelevantProperties.SUSPENDABLE_READS_NOWAIT;
import static org.apache.cassandra.metrics.CassandraMetricsRegistry.Metrics;

/**
 * Thrown inside a non-blocking read scope when a read would have to wait for storage. The read is abandoned and
 * redone where blocking is allowed.
 *
 * Deliberately not an IOException, CorruptSSTableException, IllegalArgumentException or IndexOutOfBoundsException:
 * sstable readers mark the sstable suspect on those.
 */
public final class ReadWouldBlockException extends RuntimeException
{
    public static final boolean ENABLED = SUSPENDABLE_READS.getBoolean();
    /** In scope, a chunk-cache miss reads from the page cache if it can without blocking ({@link ChannelProxy#read}). */
    public static final boolean NOWAIT = ENABLED && SUSPENDABLE_READS_NOWAIT.getBoolean();

    // Preallocated and stackless: thrown on every chunk-cache miss in scope, so it must cost no allocation.
    public static final ReadWouldBlockException INSTANCE = new ReadWouldBlockException();

    private static final class State
    {
        boolean inScope;
        boolean gaveUp;
    }

    private static final FastThreadLocal<State> STATE = new FastThreadLocal<>()
    {
        @Override
        protected State initialValue()
        {
            return new State();
        }
    };

    private ReadWouldBlockException()
    {
        super("read would block on storage", null, false, false);
    }

    /** Until {@link #exitScope()}, reads on this thread throw {@link #INSTANCE} instead of loading from storage. */
    public static void enterScope()
    {
        State s = STATE.get();
        s.inScope = true;
        s.gaveUp = false;
    }

    public static void exitScope()
    {
        State s = STATE.get();
        s.inScope = false;
        s.gaveUp = false;
    }

    public static boolean inScope()
    {
        return ENABLED && STATE.get().inScope;
    }

    /**
     * True while the read on this thread is unwinding after giving up. It is redone elsewhere and records its own
     * metrics and warnings, so the abandoned attempt must not.
     */
    public static boolean gaveUp()
    {
        return ENABLED && STATE.get().gaveUp;
    }

    /** Marks this thread's read as given up; throw the result. */
    public static ReadWouldBlockException giveUp()
    {
        STATE.get().gaveUp = true;
        return INSTANCE;
    }

    /** Throws if this thread must not block on storage. */
    public static void checkMayBlock()
    {
        if (inScope())
            throw giveUp();
    }

    /** Throws if this thread must not block on storage, unless its file reads can ask the page cache first. */
    public static void checkMayBlockUnlessNowait()
    {
        if (!NOWAIT)
            checkMayBlock();
    }

    /** A read in scope found its bytes in the page cache. */
    static void countPageCacheRead()
    {
        PageCache.reads.inc();
    }

    /** A read in scope would have waited for the device: gives up. */
    static ReadWouldBlockException pageCacheMiss()
    {
        PageCache.misses.inc();
        return giveUp();
    }

    @VisibleForTesting
    public static long pageCacheReads()
    {
        return PageCache.reads.getCount();
    }

    @VisibleForTesting
    public static long pageCacheMisses()
    {
        return PageCache.misses.getCount();
    }

    /** At the file read itself: reaching it in scope means a path the rebufferer checks miss. Counted, then refused. */
    public static void checkStorageRead()
    {
        if (inScope())
        {
            Tripwire.uncheckedStorageReads.inc();
            throw giveUp();
        }
    }

    @VisibleForTesting
    public static long uncheckedStorageReads()
    {
        return Tripwire.uncheckedStorageReads.getCount();
    }

    // Registered on first use only, like Tripwire
    private static final class PageCache
    {
        private static final DefaultNameFactory FACTORY = new DefaultNameFactory(ClientMetrics.TYPE_NAME);
        static final Counter reads = Metrics.counter(FACTORY.createMetricName("CqlInlineReadPageCacheReads"));
        static final Counter misses = Metrics.counter(FACTORY.createMetricName("CqlInlineReadPageCacheMisses"));
    }

    // Registered on first use only: offline tools read files through this class without a metrics registry to fill.
    private static final class Tripwire
    {
        /** File reads attempted inside the scope. Must stay 0. */
        static final Counter uncheckedStorageReads = Metrics.counter(new DefaultNameFactory(ClientMetrics.TYPE_NAME).createMetricName("CqlInlineReadUncheckedStorageReads"));
    }
}
