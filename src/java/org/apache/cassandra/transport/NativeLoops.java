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

import java.util.ArrayList;
import java.util.BitSet;
import java.util.List;
import java.util.concurrent.ThreadFactory;
import java.util.concurrent.atomic.AtomicInteger;

import com.google.common.annotations.VisibleForTesting;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import org.apache.cassandra.concurrent.ThreadAffinity;
import org.apache.cassandra.utils.NativeLibrary;

import io.netty.channel.EventLoopGroup;
import io.netty.util.concurrent.DefaultThreadFactory;
import io.netty.util.concurrent.EventExecutor;
import io.netty.util.concurrent.FastThreadLocal;

import static org.apache.cassandra.config.CassandraRelevantProperties.CQL_NATIVE_LOOPS;
import static org.apache.cassandra.config.CassandraRelevantProperties.CQL_NATIVE_LOOP_CPUS;

/**
 * Sizes, and optionally pins, the native-transport event loops: the threads that decode requests and, with inline
 * reads, run them to completion. By default Netty starts twice as many loops as processors, so most sleep and every
 * hand-off to one pays a wake-up; one busy loop per core avoids that.
 */
public final class NativeLoops
{
    private static final Logger logger = LoggerFactory.getLogger(NativeLoops.class);

    /** The running loops, for work routed to them from elsewhere; null when the native transport is not running. */
    private static volatile EventExecutor[] loops;

    /** This thread's index in {@link #loops}, found on first use for each published array; -1 if not a loop. */
    private static final FastThreadLocal<Slot> index = new FastThreadLocal<Slot>()
    {
        @Override
        protected Slot initialValue()
        {
            return new Slot();
        }
    };

    private static final class Slot
    {
        EventExecutor[] of;
        int index = -1;
    }

    private NativeLoops() {}

    /** Publish {@code group}'s loops (see {@link #loops()}). */
    public static void register(EventLoopGroup group)
    {
        List<EventExecutor> all = new ArrayList<>();
        group.forEach(all::add);
        // Submitting nothing here keeps Netty's lazy thread start: a loop's thread starts with its first channel
        loops = all.toArray(new EventExecutor[0]);
    }

    public static void unregister()
    {
        loops = null;
    }

    /** @return the native-transport loops, or null if none are running */
    public static EventExecutor[] loops()
    {
        return loops;
    }

    /** @return the index in {@link #loops()} of the loop running this thread, or -1 if this is not a registered loop */
    public static int currentIndex()
    {
        EventExecutor[] published = loops;
        if (published == null)
            return -1;
        Slot slot = index.get();
        if (slot.of != published)
        {
            slot.of = published;
            slot.index = -1;
            for (int i = 0; i < published.length; i++)
                if (published[i].inEventLoop())
                    slot.index = i;
        }
        return slot.index;
    }

    /** @return how many loops to create; 0 means Netty's default */
    public static int count()
    {
        int[] cpus = cpus(CQL_NATIVE_LOOP_CPUS.getString());
        return cpus != null ? cpus.length : Math.max(0, CQL_NATIVE_LOOPS.getInt());
    }

    /**
     * A factory that names and prioritises threads as Netty's own default does for {@code group}, so thread names and
     * behaviour are unchanged when nothing is pinned. With CPUs listed, each new thread pins itself to the next one.
     */
    public static ThreadFactory threadFactory(Class<?> group)
    {
        int[] cpus = cpus(CQL_NATIVE_LOOP_CPUS.getString());
        if (cpus == null)
            return new DefaultThreadFactory(group, Thread.MAX_PRIORITY);
        if (!ThreadAffinity.recordBeforePinning())
        {
            logger.warn("Could not read this thread's CPUs; native-transport loops stay unpinned, so the threads they start do not inherit a pin");
            return new DefaultThreadFactory(group, Thread.MAX_PRIORITY);
        }

        // Netty creates one long-lived thread per loop, so creation order assigns each loop its own CPU
        AtomicInteger next = new AtomicInteger();
        return new DefaultThreadFactory(group, Thread.MAX_PRIORITY)
        {
            @Override
            protected Thread newThread(Runnable r, String name)
            {
                int cpu = cpus[Math.floorMod(next.getAndIncrement(), cpus.length)];
                return super.newThread(() -> {
                    pin(cpu, name);
                    r.run();
                }, name);
            }
        };
    }

    private static void pin(int cpu, String name)
    {
        BitSet set = new BitSet();
        set.set(cpu);
        if (!NativeLibrary.trySetCurrentThreadAffinity(set))
            logger.warn("Could not pin native-transport loop {} to CPU {}; it stays unpinned", name, cpu);
    }

    /**
     * Parse a CPU list ({@code ,}-separated CPUs or {@code a-b} ranges), keeping the listed order.
     * @return the CPUs, or null if {@code spec} is unset or blank
     */
    @VisibleForTesting
    static int[] cpus(String spec)
    {
        if (spec == null || spec.trim().isEmpty())
            return null;

        BitSet seen = new BitSet();
        List<Integer> out = new ArrayList<>();
        for (String item : spec.split(","))
        {
            String[] range = item.trim().split("-");
            int from = Integer.parseInt(range[0].trim());
            int to = range.length == 1 ? from : Integer.parseInt(range[1].trim());
            if (range.length > 2 || from < 0 || to < from)
                throw new IllegalArgumentException("Bad CPU range '" + item + "' in " + CQL_NATIVE_LOOP_CPUS.getKey() + '=' + spec);
            for (int cpu = from; cpu <= to; cpu++)
            {
                if (seen.get(cpu))
                    throw new IllegalArgumentException("CPU " + cpu + " listed twice in " + CQL_NATIVE_LOOP_CPUS.getKey() + '=' + spec);
                seen.set(cpu);
                out.add(cpu);
            }
        }
        return out.stream().mapToInt(Integer::intValue).toArray();
    }
}
