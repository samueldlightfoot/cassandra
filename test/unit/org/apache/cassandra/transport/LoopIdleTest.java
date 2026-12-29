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

import java.nio.channels.spi.SelectorProvider;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicLong;

import org.junit.After;
import org.junit.Test;

import org.apache.cassandra.utils.FBUtilities;

import io.netty.channel.DefaultSelectStrategyFactory;
import io.netty.channel.EventLoopGroup;
import io.netty.channel.SelectStrategy;
import io.netty.channel.SelectStrategyFactory;
import io.netty.channel.epoll.Epoll;
import io.netty.channel.epoll.EpollEventLoopGroup;
import io.netty.channel.nio.NioEventLoopGroup;
import io.netty.util.concurrent.AbstractEventExecutor;
import io.netty.util.concurrent.DefaultEventExecutor;
import io.netty.util.concurrent.DefaultThreadFactory;
import io.netty.util.concurrent.Future;
import io.netty.util.concurrent.ScheduledFuture;
import io.netty.util.internal.ThreadExecutorMap;

import static org.apache.cassandra.config.CassandraRelevantProperties.CQL_ASYNC_REQUESTS;
import static org.apache.cassandra.config.CassandraRelevantProperties.CQL_INLINE_READS;
import static org.apache.cassandra.config.CassandraRelevantProperties.CQL_LOOP_IDLE;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

public class LoopIdleTest
{
    private static final long TICK = 100, WARM = 1_000;

    @After
    public void reset()
    {
        CQL_LOOP_IDLE.reset();
        CQL_INLINE_READS.reset();
        CQL_ASYNC_REQUESTS.reset();
    }

    @Test
    public void modesParse()
    {
        assertThat(LoopIdle.mode("off")).isEqualTo(LoopIdle.Mode.OFF);
        assertThat(LoopIdle.mode(" TIMED ")).isEqualTo(LoopIdle.Mode.TIMED);
        assertThat(LoopIdle.mode("spin")).isEqualTo(LoopIdle.Mode.SPIN);
        assertThat(LoopIdle.mode("auto")).isEqualTo(LoopIdle.Mode.AUTO);
        assertThatThrownBy(() -> LoopIdle.mode("poll")).isInstanceOf(IllegalArgumentException.class);
    }

    @Test
    public void autoIsTimedOnlyWhenLoopsRunRequests()
    {
        assertThat(LoopIdle.resolve(LoopIdle.Mode.AUTO, true)).isEqualTo(LoopIdle.Mode.TIMED);
        assertThat(LoopIdle.resolve(LoopIdle.Mode.AUTO, false)).isEqualTo(LoopIdle.Mode.OFF);
        assertThat(LoopIdle.resolve(LoopIdle.Mode.SPIN, false)).isEqualTo(LoopIdle.Mode.SPIN);
        assertThat(LoopIdle.resolve(LoopIdle.Mode.OFF, true)).isEqualTo(LoopIdle.Mode.OFF);
    }

    @Test
    public void defaultFollowsInlineReads()
    {
        assertThat(LoopIdle.selectStrategyFactory()).as("inline reads off").isSameAs(DefaultSelectStrategyFactory.INSTANCE);
        CQL_INLINE_READS.setBoolean(true);
        assertThat(LoopIdle.selectStrategyFactory()).as("inline reads inert without async requests").isSameAs(DefaultSelectStrategyFactory.INSTANCE);
        CQL_ASYNC_REQUESTS.setBoolean(true);
        assertThat(LoopIdle.selectStrategyFactory().newSelectStrategy()).isInstanceOf(LoopIdle.Timed.class);
        CQL_LOOP_IDLE.setString("off");
        assertThat(LoopIdle.selectStrategyFactory()).isSameAs(DefaultSelectStrategyFactory.INSTANCE);
    }

    @Test
    public void timedTicksWhileWarmAndStopsWhenCold()
    {
        FakeLoop loop = new FakeLoop();
        LoopIdle.Timed timed = new LoopIdle.Timed(TICK, WARM, loop::now);
        onLoop(loop, () -> {
            assertThat(timed.calculateStrategy(() -> 0, false)).isEqualTo(SelectStrategy.SELECT);
            assertThat(timed.ticking()).isTrue();
            assertThat(loop.pending.size()).isEqualTo(1);

            // No work: every iteration is a tick's own, so the loop goes cold after WARM
            int iterations = 0;
            while (timed.ticking())
            {
                loop.fireTick();
                timed.calculateStrategy(() -> 0, false);
                assertThat(++iterations).isLessThanOrEqualTo((int) (WARM / TICK) + 2);
            }
            assertThat(loop.now()).isGreaterThan(WARM);
            assertThat(loop.pending).isEmpty();

            // The loop above ran the cold tick's own iteration without restarting; the next wake-up is work
            loop.advance(5 * WARM);
            timed.calculateStrategy(() -> 1, true);
            assertThat(timed.ticking()).isTrue();
            assertThat(loop.pending.size()).isEqualTo(1);
        });
    }

    @Test
    public void timedWorkKeepsTheLoopWarm()
    {
        FakeLoop loop = new FakeLoop();
        LoopIdle.Timed timed = new LoopIdle.Timed(TICK, WARM, loop::now);
        onLoop(loop, () -> {
            timed.calculateStrategy(() -> 0, false);
            for (int i = 0; i < 10 * WARM / TICK; i++)
            {
                // Each tick period: one iteration woken by I/O, one woken by the tick's timer
                timed.calculateStrategy(() -> 1, false);
                timed.calculateStrategy(() -> 0, false);
                loop.fireTick();
                assertThat(timed.ticking()).isTrue();
            }
            assertThat(loop.pending.size()).isEqualTo(1);
        });
    }

    @Test
    public void timedOffALoopNeverTicks() throws Exception
    {
        LoopIdle.Timed timed = new LoopIdle.Timed(TICK, WARM, System::nanoTime);
        assertThat(timed.calculateStrategy(() -> 7, true)).isEqualTo(7);
        assertThat(timed.calculateStrategy(() -> 0, false)).isEqualTo(SelectStrategy.SELECT);
        assertThat(timed.ticking()).isFalse();
    }

    @Test
    public void timedFailureFallsBackWithoutThrowing()
    {
        FakeLoop loop = new FakeLoop();
        loop.refuse = true;
        LoopIdle.Timed timed = new LoopIdle.Timed(TICK, WARM, loop::now);
        onLoop(loop, () -> {
            assertThat(timed.calculateStrategy(() -> 0, false)).isEqualTo(SelectStrategy.SELECT);
            assertThat(timed.ticking()).isFalse();
            loop.refuse = false;
            timed.calculateStrategy(() -> 0, false);
            assertThat(timed.ticking()).as("a failed loop stays on Netty's default wait").isFalse();
        });
    }

    @Test
    public void spinReturnsAtOnceOnIo() throws Exception
    {
        DefaultEventExecutor loop = new DefaultEventExecutor();
        try
        {
            AtomicLong clock = new AtomicLong();
            LoopIdle.Spin spin = new LoopIdle.Spin(TICK, () -> clock.addAndGet(1));
            long hits = LoopIdle.spinHits();
            onLoop(loop, () -> assertThat(spin.calculateStrategy(() -> 3, false)).isEqualTo(3));
            assertThat(LoopIdle.spinHits()).isEqualTo(hits + 1);
            assertThat(clock.get()).isLessThan(TICK);
        }
        finally
        {
            loop.shutdownGracefully(0, 0, TimeUnit.SECONDS);
        }
    }

    @Test
    public void spinReturnsAtOnceOnAQueuedTask() throws Exception
    {
        DefaultEventExecutor loop = new DefaultEventExecutor();
        CountDownLatch release = new CountDownLatch(1);
        try
        {
            // Hold the executor's thread so the next task stays queued
            loop.execute(() -> { try { release.await(); } catch (InterruptedException e) { Thread.currentThread().interrupt(); } });
            loop.execute(() -> {});
            AtomicLong clock = new AtomicLong();
            LoopIdle.Spin spin = new LoopIdle.Spin(TICK, () -> clock.addAndGet(1));
            onLoop(loop, () -> assertThat(spin.calculateStrategy(() -> 0, false)).isEqualTo(0));
            assertThat(clock.get()).isLessThan(TICK);
        }
        finally
        {
            release.countDown();
            loop.shutdownGracefully(0, 0, TimeUnit.SECONDS);
        }
    }

    @Test
    public void spinGivesUpAfterItsBound() throws Exception
    {
        DefaultEventExecutor loop = new DefaultEventExecutor();
        try
        {
            AtomicLong clock = new AtomicLong(), polls = new AtomicLong();
            LoopIdle.Spin spin = new LoopIdle.Spin(TICK, () -> clock.addAndGet(10));
            onLoop(loop, () -> assertThat(spin.calculateStrategy(() -> { polls.incrementAndGet(); return 0; }, false))
                               .isEqualTo(SelectStrategy.SELECT));
            assertThat(polls.get()).isBetween(TICK / 10 - 1, TICK / 10 + 1);
            assertThat(spin.calculateStrategy(() -> 5, true)).as("with tasks it never spins").isEqualTo(5);
        }
        finally
        {
            loop.shutdownGracefully(0, 0, TimeUnit.SECONDS);
        }
    }

    /** Every mode on a real loop: tasks from other threads, scheduled tasks and shutdown behave as with Netty's own wait. */
    @Test
    public void realLoopsServeTasksPromptly() throws Exception
    {
        List<SelectStrategyFactory> strategies = List.of(
            () -> new LoopIdle.Timed(TimeUnit.MICROSECONDS.toNanos(200), TimeUnit.MILLISECONDS.toNanos(2), System::nanoTime),
            () -> new LoopIdle.Spin(TimeUnit.MICROSECONDS.toNanos(200), System::nanoTime));
        for (SelectStrategyFactory strategy : strategies)
        {
            List<EventLoopGroup> groups = new ArrayList<>();
            groups.add(new NioEventLoopGroup(1, new DefaultThreadFactory("loop-idle-nio"), SelectorProvider.provider(), strategy));
            if (FBUtilities.isLinux)
                groups.add(new EpollEventLoopGroup(1, new DefaultThreadFactory("loop-idle-epoll"), strategy));
            assertThat(!FBUtilities.isLinux || Epoll.isAvailable()).as("epoll on Linux").isTrue();
            for (EventLoopGroup group : groups)
            {
                try
                {
                    for (int i = 0; i < 200; i++)
                    {
                        long start = System.nanoTime();
                        group.submit(() -> {}).get(1, TimeUnit.SECONDS);
                        // A warm loop can be mid-sleep for at most a tick; far below this bound either way
                        assertThat(System.nanoTime() - start).isLessThan(TimeUnit.MILLISECONDS.toNanos(100));
                        if (i % 50 == 0)
                            Thread.sleep(5);   // let the loop go cold, then wake it again
                    }
                    Future<?> later = group.schedule(() -> {}, 1, TimeUnit.MILLISECONDS);
                    later.get(1, TimeUnit.SECONDS);
                }
                finally
                {
                    assertThat(group.shutdownGracefully(0, 1, TimeUnit.SECONDS).await(5, TimeUnit.SECONDS)).isTrue();
                }
            }
        }
    }

    private static void onLoop(io.netty.util.concurrent.EventExecutor loop, ThrowingRunnable body)
    {
        ThreadExecutorMap.apply(() -> {
            try
            {
                body.run();
            }
            catch (Exception e)
            {
                throw new AssertionError(e);
            }
        }, loop).run();
    }

    private interface ThrowingRunnable
    {
        void run() throws Exception;
    }

    /** A loop whose clock and timer the test drives. */
    private static final class FakeLoop extends AbstractEventExecutor
    {
        final ArrayDeque<Runnable> pending = new ArrayDeque<>();
        private long now;
        boolean refuse;

        long now() { return now; }
        void advance(long nanos) { now += nanos; }

        void fireTick()
        {
            now += TICK;
            pending.poll().run();
        }

        @Override
        public ScheduledFuture<?> schedule(Runnable command, long delay, TimeUnit unit)
        {
            if (refuse)
                throw new IllegalStateException("refused");
            pending.add(command);
            return null;
        }

        @Override public boolean inEventLoop(Thread thread) { return true; }
        @Override public boolean isShuttingDown() { return false; }
        @Override public Future<?> shutdownGracefully(long quietPeriod, long timeout, TimeUnit unit) { throw new UnsupportedOperationException(); }
        @Override public Future<?> terminationFuture() { throw new UnsupportedOperationException(); }
        @Override public void shutdown() { throw new UnsupportedOperationException(); }
        @Override public boolean isShutdown() { return false; }
        @Override public boolean isTerminated() { return false; }
        @Override public boolean awaitTermination(long timeout, TimeUnit unit) { return false; }
        @Override public void execute(Runnable command) { throw new UnsupportedOperationException(); }
    }
}
