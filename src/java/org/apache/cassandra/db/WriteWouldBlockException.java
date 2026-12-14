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

import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.UnaryOperator;

import com.codahale.metrics.Counter;
import com.codahale.metrics.Gauge;
import com.google.common.annotations.VisibleForTesting;

import org.apache.cassandra.concurrent.ExecutorLocals;
import org.apache.cassandra.concurrent.ExecutorPlus;
import org.apache.cassandra.concurrent.Stage;
import org.apache.cassandra.metrics.DefaultNameFactory;
import org.apache.cassandra.metrics.MessagingMetrics;

import io.netty.util.concurrent.FastThreadLocal;

import static org.apache.cassandra.concurrent.ExecutorFactory.Global.executorFactory;
import static org.apache.cassandra.config.CassandraRelevantProperties.CQL_REPLICA_WRITES_ON_LOOP;
import static org.apache.cassandra.metrics.CassandraMetricsRegistry.Metrics;

/**
 * Thrown inside a write scope, entered only on an event loop, where an apply would otherwise wait. Before the commit
 * log append nothing has changed, and the whole apply is redone on {@code Stage.MUTATION}. After it, the rest of the
 * apply is handed off as a continuation ({@link #handOffContinuation}) that keeps the write's op group and commit log
 * position: the entry is never logged twice.
 * <p>
 * Not an {@code InvalidRequestException} and passed through {@code ColumnFamilyStore.apply} unwrapped, so the caller
 * that knows which half of the apply it is in can catch it.
 */
public final class WriteWouldBlockException extends RuntimeException
{
    public static final boolean ENABLED = CQL_REPLICA_WRITES_ON_LOOP.getBoolean();

    public enum Reason
    {
        /** The periodic commit log has not synced for longer than writers are allowed to run ahead. */
        SYNC_LAG("SyncLag"),
        /** The commit log segment is full and the next is not ready. */
        SEGMENT("Segment"),
        /** Memtable memory is at its limit. */
        MEMORY("Memory"),
        /** Another thread holds the memtable shard's lock, and may be parked holding it. */
        SHARD_LOCK("ShardLock"),
        /** The schema changed since the write was routed: a view, an index or the memtable type no longer qualifies. */
        INELIGIBLE("Ineligible");

        final String metricSuffix;
        // Preallocated and stackless: a give-up must cost no allocation
        final WriteWouldBlockException exception;

        Reason(String metricSuffix)
        {
            this.metricSuffix = metricSuffix;
            this.exception = new WriteWouldBlockException(this);
        }
    }

    public final Reason reason;

    private static final class State
    {
        boolean inScope;
        /** Memtable shard locks this thread holds; see {@link #mayGiveUp()}. */
        int locksHeld;
        HandOff rest;
    }

    /** Work a loop's write left for another thread, and whether it holds the write's op group open. */
    public static final class HandOff implements Runnable
    {
        private final Runnable rest;
        private final boolean holdsWriteGroup;

        private HandOff(Runnable rest, boolean holdsWriteGroup)
        {
            this.rest = rest;
            this.holdsWriteGroup = holdsWriteGroup;
        }

        public boolean holdsWriteGroup()
        {
            return holdsWriteGroup;
        }

        /** The same hand-off, running {@code wrapper}'s result instead. */
        public HandOff wrap(UnaryOperator<Runnable> wrapper)
        {
            return new HandOff(wrapper.apply(rest), holdsWriteGroup);
        }

        @Override
        public void run()
        {
            rest.run();
        }

        /**
         * Runs the rest, then {@code then}, carrying {@code locals}: a redo on {@code stage}; a continuation on its own
         * executor. A continuation holds a write op group, which every flush waits for, so it must never queue behind
         * stage work: stage writers can be parked waiting for that flush to free memory, or for metadata whose
         * application waits for a flush.
         */
        public void execute(ExecutorLocals locals, Stage stage, Runnable then)
        {
            Runnable task = () -> {
                try
                {
                    rest.run();
                }
                finally
                {
                    then.run();
                }
            };
            if (holdsWriteGroup)
                Continuations.execute(locals, task);
            else
                stage.execute(locals, task);
        }
    }

    private static final FastThreadLocal<State> STATE = new FastThreadLocal<>()
    {
        @Override
        protected State initialValue()
        {
            return new State();
        }
    };

    private WriteWouldBlockException(Reason reason)
    {
        super("write would block: " + reason, null, false, false);
        this.reason = reason;
    }

    /** Until {@link #exitScope()}, writes on this thread give up or hand over instead of waiting. */
    public static void enterScope()
    {
        State s = STATE.get();
        s.inScope = true;
        s.locksHeld = 0;
        s.rest = null;
    }

    /** @return a hand-off not yet taken, which the caller must execute, or null */
    public static HandOff exitScope()
    {
        State s = STATE.get();
        HandOff rest = s.rest;
        s.inScope = false;
        s.locksHeld = 0;
        s.rest = null;
        return rest;
    }

    /** True if this thread must not park: memtable allocation overshoots its limit instead of waiting. */
    public static boolean inScope()
    {
        return ENABLED && STATE.get().inScope;
    }

    /**
     * True if this thread must give up instead of waiting. Not while it holds a memtable shard lock: a nested put (an
     * index table's) would abandon a half-applied update, so it waits as the stage would.
     */
    public static boolean mayGiveUp()
    {
        if (!ENABLED)
            return false;
        State s = STATE.get();
        return s.inScope && s.locksHeld == 0;
    }

    public static WriteWouldBlockException giveUp(Reason reason)
    {
        return reason.exception;
    }

    public static void lockAcquired()
    {
        STATE.get().locksHeld++;
    }

    public static void lockReleased()
    {
        STATE.get().locksHeld--;
    }

    /** Leaves a redo of the whole apply, which holds nothing, for the scope's owner to execute. */
    public static void handOff(Runnable redo)
    {
        handOff(new HandOff(redo, false));
    }

    /** Leaves the rest of an apply already in the commit log, inside its op group, for the scope's owner to execute. */
    public static void handOffContinuation(Runnable rest)
    {
        handOff(new HandOff(rest, true));
    }

    public static void handOff(HandOff rest)
    {
        State s = STATE.get();
        assert s.inScope && s.rest == null;
        s.rest = rest;
    }

    /** @return what was handed off, or null; the caller now owns executing it */
    public static HandOff takeHandOff()
    {
        State s = STATE.get();
        HandOff rest = s.rest;
        s.rest = null;
        return rest;
    }

    /** Count this as given up before the commit log append: the stage redoes the whole apply. */
    public void countGiveUp()
    {
        Counters.gaveUp.inc();
        Counters.gaveUpBy[reason.ordinal()].inc();
    }

    /** Count this as a continuation: the stage finishes an apply already in the commit log. */
    public void countContinuation()
    {
        Counters.continuations.inc();
        Counters.continuationsBy[reason.ordinal()].inc();
    }

    @VisibleForTesting
    public static long gaveUpCount(Reason reason)
    {
        return Counters.gaveUpBy[reason.ordinal()].getCount();
    }

    @VisibleForTesting
    public static long continuationCount(Reason reason)
    {
        return Counters.continuationsBy[reason.ordinal()].getCount();
    }

    @VisibleForTesting
    public static int peakConcurrentContinuations()
    {
        return Continuations.peak.get();
    }

    /**
     * Unbounded, so a continuation never waits for a thread. Its only waits are memtable memory and the shard lock, and
     * a flush frees both: the flush's barrier marks every older write op group blocking, which lets an allocation
     * overshoot instead of parking, and the lock's holder writes the same memtable, so its group is older too.
     */
    private static final class Continuations
    {
        static final ExecutorPlus executor = executorFactory().pooled("ReplicaWriteContinuation", Integer.MAX_VALUE);
        static final AtomicInteger running = new AtomicInteger();
        static final AtomicInteger peak = new AtomicInteger();

        static
        {
            DefaultNameFactory factory = new DefaultNameFactory(MessagingMetrics.TYPE_NAME);
            Metrics.register(factory.createMetricName("ReplicaWriteContinuationsRunning"), (Gauge<Integer>) running::get);
            Metrics.register(factory.createMetricName("ReplicaWriteContinuationsPeak"), (Gauge<Integer>) peak::get);
        }

        static void execute(ExecutorLocals locals, Runnable task)
        {
            executor.execute(locals, () -> {
                peak.accumulateAndGet(running.incrementAndGet(), Math::max);
                try
                {
                    task.run();
                }
                finally
                {
                    running.decrementAndGet();
                }
            });
        }
    }

    // Registered on first use only: offline tools apply mutations through classes that check the scope
    private static final class Counters
    {
        private static final DefaultNameFactory FACTORY = new DefaultNameFactory(MessagingMetrics.TYPE_NAME);
        static final Counter gaveUp = Metrics.counter(FACTORY.createMetricName("ReplicaWritesGaveUp"));
        static final Counter continuations = Metrics.counter(FACTORY.createMetricName("ReplicaWriteContinuations"));
        static final Counter[] gaveUpBy = byReason("ReplicaWritesGaveUp");
        static final Counter[] continuationsBy = byReason("ReplicaWriteContinuations");

        private static Counter[] byReason(String prefix)
        {
            Reason[] reasons = Reason.values();
            Counter[] counters = new Counter[reasons.length];
            for (Reason reason : reasons)
                counters[reason.ordinal()] = Metrics.counter(FACTORY.createMetricName(prefix + reason.metricSuffix));
            return counters;
        }
    }
}
