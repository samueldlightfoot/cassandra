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

import java.util.concurrent.TimeUnit;
import java.util.function.LongSupplier;

import com.codahale.metrics.Counter;
import com.google.common.annotations.VisibleForTesting;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import org.apache.cassandra.metrics.ClientMetrics;
import org.apache.cassandra.metrics.DefaultNameFactory;
import org.apache.cassandra.utils.LocalizeString;
import org.apache.cassandra.utils.NoSpamLogger;

import io.netty.channel.DefaultSelectStrategyFactory;
import io.netty.channel.SelectStrategy;
import io.netty.channel.SelectStrategyFactory;
import io.netty.util.IntSupplier;
import io.netty.util.concurrent.EventExecutor;
import io.netty.util.concurrent.SingleThreadEventExecutor;
import io.netty.util.internal.ThreadExecutorMap;

import static org.apache.cassandra.config.CassandraRelevantProperties.CQL_ASYNC_REQUESTS;
import static org.apache.cassandra.config.CassandraRelevantProperties.CQL_INLINE_READS;
import static org.apache.cassandra.config.CassandraRelevantProperties.CQL_INLINE_WRITES;
import static org.apache.cassandra.config.CassandraRelevantProperties.CQL_LOOP_IDLE;
import static org.apache.cassandra.config.CassandraRelevantProperties.CQL_LOOP_IDLE_SPIN_US;
import static org.apache.cassandra.config.CassandraRelevantProperties.CQL_LOOP_IDLE_TICK_US;
import static org.apache.cassandra.config.CassandraRelevantProperties.CQL_LOOP_IDLE_WARM_US;
import static org.apache.cassandra.metrics.CassandraMetricsRegistry.Metrics;

/**
 * How a native-transport event loop waits when it has nothing to do. A loop serving steady traffic sleeps between
 * requests; if the other thread of its core is idle too, the core can enter a deep idle state whose exit costs
 * hundreds of microseconds and leaves its private caches cold, which every request then pays. Both modes keep a busy
 * loop's core out of that state:
 * <ul>
 * <li>{@code timed}: while the loop has recent work, a no-op task every tick bounds each sleep, so the idle governor
 * expects a short idle and picks a shallow state. I/O and tasks from other threads still wake the loop at once.</li>
 * <li>{@code spin}: before sleeping, the loop polls for I/O and tasks for a bounded time, as Seastar's reactor does.
 * It costs CPU that other threads on the same core could use.</li>
 * </ul>
 */
public final class LoopIdle
{
    private static final Logger logger = LoggerFactory.getLogger(LoopIdle.class);
    private static final NoSpamLogger noSpamLogger = NoSpamLogger.getLogger(logger, 1, TimeUnit.MINUTES);
    private static final DefaultNameFactory FACTORY = new DefaultNameFactory(ClientMetrics.TYPE_NAME);

    enum Mode { OFF, TIMED, SPIN, AUTO }

    private static final Counter ticks = Metrics.counter(FACTORY.createMetricName("LoopIdleTicks"));
    private static final Counter spins = Metrics.counter(FACTORY.createMetricName("LoopIdleSpins"));
    /** Spins that found I/O or a task before giving up. */
    private static final Counter spinHits = Metrics.counter(FACTORY.createMetricName("LoopIdleSpinHits"));
    /** CPU time spent spinning, so CPU per request can be reported without it. */
    private static final Counter spinNanos = Metrics.counter(FACTORY.createMetricName("LoopIdleSpinNanos"));

    private LoopIdle() {}

    public static long ticks() { return ticks.getCount(); }
    public static long spins() { return spins.getCount(); }
    public static long spinHits() { return spinHits.getCount(); }
    public static long spinNanos() { return spinNanos.getCount(); }

    @VisibleForTesting
    static Mode mode(String value)
    {
        return Mode.valueOf(LocalizeString.toUpperCaseLocalized(value.trim()));
    }

    /** {@code auto} waits timed only when requests run on the loops. Otherwise the request pools' threads, which spin
     * briefly before parking, keep the cores out of deep idle, and disabling deep idle did not change the read tail. */
    @VisibleForTesting
    static Mode resolve(Mode mode, boolean loopsRunRequests)
    {
        return mode != Mode.AUTO ? mode : loopsRunRequests ? Mode.TIMED : Mode.OFF;
    }

    /** The select strategy for native-transport loops, from the startup properties. */
    public static SelectStrategyFactory selectStrategyFactory()
    {
        boolean loopsRunRequests = CQL_ASYNC_REQUESTS.getBoolean() && (CQL_INLINE_READS.getBoolean() || CQL_INLINE_WRITES.getBoolean());
        Mode mode = resolve(mode(CQL_LOOP_IDLE.getString()), loopsRunRequests);
        long tick = TimeUnit.MICROSECONDS.toNanos(CQL_LOOP_IDLE_TICK_US.getLong());
        long warm = TimeUnit.MICROSECONDS.toNanos(CQL_LOOP_IDLE_WARM_US.getLong());
        long spin = TimeUnit.MICROSECONDS.toNanos(CQL_LOOP_IDLE_SPIN_US.getLong());
        if (mode != Mode.OFF)
            logger.info("Native-transport loops idle mode {} (tick {} us, warm {} us, spin {} us)", mode,
                        CQL_LOOP_IDLE_TICK_US.getLong(), CQL_LOOP_IDLE_WARM_US.getLong(), CQL_LOOP_IDLE_SPIN_US.getLong());
        switch (mode)
        {
            case TIMED: return () -> new Timed(tick, warm, System::nanoTime);
            case SPIN: return () -> new Spin(spin, System::nanoTime);
            default: return DefaultSelectStrategyFactory.INSTANCE;
        }
    }

    /**
     * Netty asks a loop's strategy how to wait once per loop iteration, on the loop thread. A tick costs one
     * iteration, so more than one iteration between ticks means the loop did other work.
     */
    @VisibleForTesting
    static final class Timed implements SelectStrategy
    {
        private final long tickNanos;
        private final long warmNanos;
        private final LongSupplier clock;
        private final Runnable tick = this::tick;

        private EventExecutor loop;
        private boolean ticking;
        private boolean broken;
        private long iterations;
        private long iterationsAtTick;
        /** The iteration that ran the last tick, when the loop went cold: the next one is that tick's own. */
        private long stoppedAt = -1;
        private long lastWorkNanos;

        Timed(long tickNanos, long warmNanos, LongSupplier clock)
        {
            this.tickNanos = tickNanos;
            this.warmNanos = warmNanos;
            this.clock = clock;
        }

        @Override
        public int calculateStrategy(IntSupplier selectSupplier, boolean hasTasks) throws Exception
        {
            iterations++;
            if (!ticking && !broken && iterations > stoppedAt + 1)
                start();
            return hasTasks ? selectSupplier.get() : SelectStrategy.SELECT;
        }

        boolean ticking()
        {
            return ticking;
        }

        // Netty's run() turns a throw here into a one-second sleep of the loop, so failures switch ticking off instead
        private void start()
        {
            try
            {
                if (loop == null)
                    loop = ThreadExecutorMap.currentExecutor();
                if (loop == null)
                {
                    broken = true;
                    return;
                }
                ticking = true;
                lastWorkNanos = clock.getAsLong();
                iterationsAtTick = iterations;
                loop.schedule(tick, tickNanos, TimeUnit.NANOSECONDS);
            }
            catch (Throwable t)
            {
                stop(t);
            }
        }

        private void tick()
        {
            try
            {
                long now = clock.getAsLong();
                if (iterations - iterationsAtTick > 1)
                    lastWorkNanos = now;
                iterationsAtTick = iterations;
                if (now - lastWorkNanos > warmNanos)
                {
                    ticking = false;
                    stoppedAt = iterations;
                    return;
                }
                ticks.inc();
                loop.schedule(tick, tickNanos, TimeUnit.NANOSECONDS);
            }
            catch (Throwable t)
            {
                stop(t);
            }
        }

        private void stop(Throwable t)
        {
            ticking = false;
            broken = true;
            noSpamLogger.warn("Event loop idle ticks stopped; the loop now waits as Netty's default", t);
        }
    }

    /** Polls for I/O and the loop's task queue before letting Netty block. */
    @VisibleForTesting
    static final class Spin implements SelectStrategy
    {
        private final long spinNanosMax;
        private final LongSupplier clock;
        private SingleThreadEventExecutor loop;
        private boolean broken;

        Spin(long spinNanosMax, LongSupplier clock)
        {
            this.spinNanosMax = spinNanosMax;
            this.clock = clock;
        }

        @Override
        public int calculateStrategy(IntSupplier selectSupplier, boolean hasTasks) throws Exception
        {
            if (hasTasks)
                return selectSupplier.get();
            if (loop == null && !broken)
            {
                EventExecutor e = ThreadExecutorMap.currentExecutor();
                if (e instanceof SingleThreadEventExecutor)
                    loop = (SingleThreadEventExecutor) e;
                else
                    broken = true;
            }
            if (broken)
                return SelectStrategy.SELECT;

            long start = clock.getAsLong(), now = start;
            spins.inc();
            // A task submitted while the loop spins does not wake it (Netty writes the wakeup only to a blocked
            // loop), so the queue is polled with the I/O
            while (now - start < spinNanosMax)
            {
                int ready = selectSupplier.get();
                if (ready > 0 || loop.pendingTasks() > 0)
                {
                    spinHits.inc();
                    spinNanos.inc(clock.getAsLong() - start);
                    return ready;
                }
                Thread.onSpinWait();
                now = clock.getAsLong();
            }
            spinNanos.inc(now - start);
            return SelectStrategy.SELECT;
        }
    }
}
