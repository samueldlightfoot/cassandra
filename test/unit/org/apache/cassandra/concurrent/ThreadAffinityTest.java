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

package org.apache.cassandra.concurrent;

import java.util.BitSet;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;

import org.junit.After;
import org.junit.Test;

import org.apache.cassandra.transport.NativeLoops;
import org.apache.cassandra.utils.NativeLibrary;

import io.netty.channel.nio.NioEventLoopGroup;

import static org.apache.cassandra.config.CassandraRelevantProperties.CQL_NATIVE_LOOP_CPUS;
import static org.junit.Assert.assertEquals;
import static org.junit.Assume.assumeTrue;

public class ThreadAffinityTest
{
    @After
    public void reset()
    {
        CQL_NATIVE_LOOP_CPUS.reset();
    }

    @Test
    public void poolWorkerStartedByPinnedLoopGetsEveryCpu() throws Throwable
    {
        BitSet all = NativeLibrary.tryGetCurrentThreadAffinity();
        assumeTrue("needs sched_getaffinity (Linux)", all != null);
        assumeTrue("needs two CPUs", all.cardinality() >= 2);
        int cpu = all.nextSetBit(0);
        BitSet one = new BitSet();
        one.set(cpu);

        CQL_NATIVE_LOOP_CPUS.setString(Integer.toString(cpu));
        NioEventLoopGroup loop = new NioEventLoopGroup(1, NativeLoops.threadFactory(NioEventLoopGroup.class));
        SharedExecutorPool pool = new SharedExecutorPool("ThreadAffinityTest");
        try
        {
            LocalAwareExecutorPlus stage = pool.newExecutor(1, "test", "ThreadAffinityTest");
            CompletableFuture<BitSet> worker = new CompletableFuture<>();
            AtomicReference<BitSet> plain = new AtomicReference<>();
            AtomicReference<BitSet> wrapped = new AtomicReference<>();
            BitSet onLoop = loop.submit(() -> {
                // The pool has no worker yet, so this starts one on the loop's thread
                stage.execute(() -> worker.complete(NativeLibrary.tryGetCurrentThreadAffinity()));
                Thread t = new Thread(() -> plain.set(NativeLibrary.tryGetCurrentThreadAffinity()));
                t.start();
                t.join();
                Thread w = new Thread(ThreadAffinity.unpinned(() -> wrapped.set(NativeLibrary.tryGetCurrentThreadAffinity())));
                w.start();
                w.join();
                return NativeLibrary.tryGetCurrentThreadAffinity();
            }).get(1, TimeUnit.MINUTES);

            assertEquals("loop pinned", one, onLoop);
            assertEquals("a plain thread inherits the loop's pin", one, plain.get());
            assertEquals("a pool worker started by the loop runs on every CPU", all, worker.get(1, TimeUnit.MINUTES));
            assertEquals("a wrapped plain thread started by the loop runs on every CPU", all, wrapped.get());
        }
        finally
        {
            loop.shutdownGracefully(0, 0, TimeUnit.SECONDS).sync();
            pool.shutdownAndWait(1, TimeUnit.MINUTES);
        }
    }
}
