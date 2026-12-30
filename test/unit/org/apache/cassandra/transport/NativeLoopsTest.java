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
import java.util.concurrent.atomic.AtomicInteger;

import org.junit.After;
import org.junit.Test;

import io.netty.channel.nio.NioEventLoopGroup;
import io.netty.util.concurrent.DefaultThreadFactory;
import io.netty.util.concurrent.EventExecutor;

import static org.apache.cassandra.config.CassandraRelevantProperties.CQL_NATIVE_LOOPS;
import static org.apache.cassandra.config.CassandraRelevantProperties.CQL_NATIVE_LOOP_CPUS;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.junit.Assert.assertArrayEquals;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertNull;

public class NativeLoopsTest
{
    @After
    public void reset()
    {
        CQL_NATIVE_LOOPS.reset();
        CQL_NATIVE_LOOP_CPUS.reset();
    }

    @Test
    public void cpusKeepListedOrder()
    {
        assertArrayEquals(new int[]{ 4, 5, 6, 9, 2 }, NativeLoops.cpus("4-6, 9,2"));
        assertArrayEquals(new int[]{ 7 }, NativeLoops.cpus("7"));
    }

    @Test
    public void blankMeansUnpinned()
    {
        assertNull(NativeLoops.cpus(null));
        assertNull(NativeLoops.cpus("  "));
    }

    @Test
    public void badListsAreRefused()
    {
        assertThatThrownBy(() -> NativeLoops.cpus("6-4")).isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> NativeLoops.cpus("1-2-3")).isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> NativeLoops.cpus("1,2,1")).isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> NativeLoops.cpus("a")).isInstanceOf(NumberFormatException.class);
    }

    @Test
    public void eachLoopKnowsItsIndex() throws Exception
    {
        NioEventLoopGroup group = new NioEventLoopGroup(3);
        try
        {
            NativeLoops.register(group);
            EventExecutor[] loops = NativeLoops.loops();
            for (int i = 0; i < loops.length; i++)
                assertEquals(i, (int) loops[i].submit(NativeLoops::currentIndex).get());
            assertEquals("not a loop thread", -1, NativeLoops.currentIndex());

            NativeLoops.unregister();
            assertEquals("unregistered loops are no longer loops", -1, (int) loops[0].submit(NativeLoops::currentIndex).get());
        }
        finally
        {
            NativeLoops.unregister();
            group.shutdownGracefully(0, 1, TimeUnit.SECONDS).syncUninterruptibly();
        }
    }

    @Test
    public void registerStartsNoThreads()
    {
        AtomicInteger started = new AtomicInteger();
        NioEventLoopGroup group = new NioEventLoopGroup(3, new DefaultThreadFactory("registerStartsNoThreads")
        {
            @Override
            protected Thread newThread(Runnable r, String name)
            {
                started.incrementAndGet();
                return super.newThread(r, name);
            }
        });
        try
        {
            NativeLoops.register(group);
            assertEquals("loop threads should start with their first channel, as without registration", 0, started.get());
        }
        finally
        {
            NativeLoops.unregister();
            group.shutdownGracefully(0, 1, TimeUnit.SECONDS).syncUninterruptibly();
        }
    }

    @Test
    public void cpuListSetsTheCount()
    {
        assertEquals(0, NativeLoops.count());
        CQL_NATIVE_LOOPS.setString("6");
        assertEquals(6, NativeLoops.count());
        CQL_NATIVE_LOOP_CPUS.setString("0-2");
        assertEquals("a CPU list overrides the plain count", 3, NativeLoops.count());
    }
}
