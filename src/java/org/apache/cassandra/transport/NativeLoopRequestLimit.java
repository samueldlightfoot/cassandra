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

import java.util.ArrayDeque;
import java.util.Queue;
import java.util.concurrent.ConcurrentLinkedQueue;

import com.codahale.metrics.Counter;
import com.codahale.metrics.Gauge;
import com.google.common.annotations.VisibleForTesting;

import org.apache.cassandra.metrics.ClientMetrics;
import org.apache.cassandra.metrics.DefaultNameFactory;

import io.netty.util.concurrent.FastThreadLocal;

import static org.apache.cassandra.config.CassandraRelevantProperties.CQL_NATIVE_LOOP_MAX_REQUESTS_IN_FLIGHT;
import static org.apache.cassandra.metrics.CassandraMetricsRegistry.Metrics;

/**
 * Bounds the client requests in flight on one native-transport loop. A read coordinated on the loop that decoded it
 * holds no thread while it waits for replicas, so nothing else limits how many a loop admits; past the cap the loop
 * stops reading its connections and TCP pushes back on the clients. Touched only by its loop's thread.
 */
public final class NativeLoopRequestLimit
{
    static final int CAP = CQL_NATIVE_LOOP_MAX_REQUESTS_IN_FLIGHT.getInt();
    // Requests handed to the request pool are bounded by the in-flight byte limits (and, run synchronously, its threads)
    private static final boolean ENABLED = CAP > 0 && (InlineRequests.INLINE_READS || InlineRequests.INLINE_WRITES);

    private static final Queue<NativeLoopRequestLimit> all = new ConcurrentLinkedQueue<>();
    private static final FastThreadLocal<NativeLoopRequestLimit> current = new FastThreadLocal<NativeLoopRequestLimit>()
    {
        @Override
        protected NativeLoopRequestLimit initialValue()
        {
            NativeLoopRequestLimit limit = new NativeLoopRequestLimit(CAP);
            all.add(limit);
            return limit;
        }
    };

    private static final DefaultNameFactory FACTORY = new DefaultNameFactory(ClientMetrics.TYPE_NAME);
    private static final Counter pauses = Metrics.counter(FACTORY.createMetricName("LoopRequestLimitPauses"));
    static
    {
        Metrics.register(FACTORY.createMetricName("LoopRequestsInFlight"), (Gauge<Long>) NativeLoopRequestLimit::inFlightOnAllLoops);
    }

    private final int cap;
    // Plain int: only this loop writes it; the gauge's read from another thread may be stale
    private int inFlight;
    private final ArrayDeque<CQLMessageHandler<?>> paused = new ArrayDeque<>();

    @VisibleForTesting
    NativeLoopRequestLimit(int cap)
    {
        this.cap = cap;
    }

    /** @return this loop's limit, or null when the cap is off or this thread is not a native-transport loop */
    static NativeLoopRequestLimit current()
    {
        return ENABLED && NativeLoops.currentIndex() >= 0 ? current.get() : null;
    }

    void acquire()
    {
        inFlight++;
    }

    boolean full()
    {
        return inFlight >= cap;
    }

    void pause(CQLMessageHandler<?> handler)
    {
        paused.add(handler);
        pauses.inc();
    }

    void release()
    {
        // Resume at half the cap, not just below it, so a full loop does not pause and resume on every reply
        if (--inFlight <= cap / 2)
        {
            CQLMessageHandler<?> handler;
            while ((handler = paused.poll()) != null)
                handler.scheduleResume();
        }
    }

    @VisibleForTesting
    int inFlight()
    {
        return inFlight;
    }

    @VisibleForTesting
    int pausedConnections()
    {
        return paused.size();
    }

    /** @return the cap in force, 0 when off */
    public static int effectiveCap()
    {
        return ENABLED ? CAP : 0;
    }

    public static long pauseCount()
    {
        return pauses.getCount();
    }

    public static long inFlightOnAllLoops()
    {
        long total = 0;
        for (NativeLoopRequestLimit limit : all)
            total += limit.inFlight;
        return total;
    }
}
