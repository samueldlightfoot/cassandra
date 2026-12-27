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

import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.LongAdder;
import java.util.function.LongSupplier;

import com.google.common.annotations.VisibleForTesting;

import static org.apache.cassandra.config.CassandraRelevantProperties.SPECULATIVE_RETRY_BUDGET;
import static org.apache.cassandra.config.CassandraRelevantProperties.SPECULATIVE_RETRY_BUDGET_MIN_PER_SECOND;
import static org.apache.cassandra.utils.MonotonicClock.Global.approxTime;

/**
 * Caps one table's speculative read retries per second at a floor plus a fraction of its speculating reads. A retry
 * sends a further replica read without cancelling the first, so when a replica slows past the speculation threshold
 * unbounded retries add replica reads and slow every replica further.
 *
 * <p>Approximate by design: reads that race a window change may count toward either window.
 */
public final class SpeculationBudget
{
    private static final long WINDOW_NANOS = TimeUnit.SECONDS.toNanos(1);
    private static final double RATIO = SPECULATIVE_RETRY_BUDGET.getDouble();
    private static final long MIN_PER_WINDOW = SPECULATIVE_RETRY_BUDGET_MIN_PER_SECOND.getLong();

    private final double ratio;
    private final long minPerWindow;
    private final LongSupplier clock;
    private final LongAdder reads = new LongAdder();
    private final LongAdder retries = new LongAdder();
    private volatile long window;
    private volatile long previousReads;

    public SpeculationBudget()
    {
        this(RATIO, MIN_PER_WINDOW, approxTime::now);
    }

    @VisibleForTesting
    SpeculationBudget(double ratio, long minPerWindow, LongSupplier clock)
    {
        this.ratio = ratio;
        this.minPerWindow = minPerWindow;
        this.clock = clock;
        this.window = clock.getAsLong() / WINDOW_NANOS;
    }

    public boolean enabled()
    {
        return ratio > 0;
    }

    /** Counts a read that may speculate. */
    public void onRead()
    {
        if (!enabled())
            return;
        roll();
        reads.increment();
    }

    /** @return true, and spends one retry, if the window's budget allows a speculative retry */
    public boolean tryAcquire()
    {
        if (!enabled())
            return true;
        roll();
        // The last window's reads bound the first moments of this one, before its own reads accumulate
        long allowed = minPerWindow + (long) (ratio * Math.max(previousReads, reads.sum()));
        if (retries.sum() >= allowed)
            return false;
        retries.increment();
        return true;
    }

    private void roll()
    {
        long now = clock.getAsLong() / WINDOW_NANOS;
        if (now <= window)
            return;
        synchronized (this)
        {
            long last = window;
            if (now <= last)
                return;
            long count = reads.sumThenReset();
            previousReads = now == last + 1 ? count : 0;
            retries.reset();
            window = now;
        }
    }
}
