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

package org.apache.cassandra.net;

import java.net.InetSocketAddress;
import java.net.SocketAddress;
import java.util.Arrays;
import java.util.Iterator;
import java.util.concurrent.ThreadLocalRandom;
import java.util.concurrent.TimeUnit;

import com.google.common.annotations.VisibleForTesting;

import io.netty.channel.Channel;
import io.netty.channel.ChannelFuture;
import io.netty.channel.ChannelPromise;
import io.netty.channel.EventLoop;
import io.netty.channel.EventLoopGroup;
import io.netty.util.concurrent.AbstractEventExecutorGroup;
import io.netty.util.concurrent.EventExecutor;
import io.netty.util.concurrent.Future; // checkstyle: permit this import

/**
 * The native-transport loops as the child group of a listener. Each accepted channel is registered on loop (source port
 * mod N). On the loop-connection listener a peer's loop i binds a source port that is i mod its own loop count, so
 * with equal counts its connection lands on our loop i, the loop its replies must reach; on the CQL listener a client
 * that picks its source ports chooses each connection's loop.
 * <p>
 * The loops belong to the native transport: shutting this group down leaves them running.
 */
public final class LoopSteeringGroup extends AbstractEventExecutorGroup implements EventLoopGroup
{
    /** Steered source ports, above the usual ephemeral ranges' starts to make collisions rare. */
    private static final int FIRST_PORT = 49152, LAST_PORT = 65535;

    private final EventLoop[] loops;

    public LoopSteeringGroup(EventExecutor[] loops)
    {
        this.loops = Arrays.stream(loops).map(EventLoop.class::cast).toArray(EventLoop[]::new);
    }

    /** @return a random port in the steered range that is {@code index} mod {@code count} */
    static int steeredPort(int index, int count)
    {
        int lowest = (FIRST_PORT - index + count - 1) / count;
        int highest = (LAST_PORT - index) / count;
        return ThreadLocalRandom.current().nextInt(lowest, highest + 1) * count + index;
    }

    @VisibleForTesting
    static int loopIndex(SocketAddress remote, int count)
    {
        return remote instanceof InetSocketAddress ? ((InetSocketAddress) remote).getPort() % count : 0;
    }

    private EventLoop loopFor(Channel channel)
    {
        return loops[loopIndex(channel.remoteAddress(), loops.length)];
    }

    @Override
    public EventLoop next()
    {
        return loops[ThreadLocalRandom.current().nextInt(loops.length)];
    }

    @Override
    public ChannelFuture register(Channel channel)
    {
        return loopFor(channel).register(channel);
    }

    @Override
    public ChannelFuture register(ChannelPromise promise)
    {
        return loopFor(promise.channel()).register(promise);
    }

    @Override
    public ChannelFuture register(Channel channel, ChannelPromise promise)
    {
        return loopFor(channel).register(channel, promise);
    }

    @Override
    public Iterator<EventExecutor> iterator()
    {
        return Arrays.<EventExecutor>asList(loops).iterator();
    }

    @Override
    public boolean isShuttingDown()
    {
        return loops[0].isShuttingDown();
    }

    @Override
    public Future<?> shutdownGracefully(long quietPeriod, long timeout, TimeUnit unit)
    {
        return terminationFuture();
    }

    @Override
    public Future<?> terminationFuture()
    {
        return loops[0].parent().terminationFuture();
    }

    @Override
    public void shutdown()
    {
    }

    @Override
    public boolean isShutdown()
    {
        return loops[0].isShutdown();
    }

    @Override
    public boolean isTerminated()
    {
        return loops[0].isTerminated();
    }

    @Override
    public boolean awaitTermination(long timeout, TimeUnit unit) throws InterruptedException
    {
        return loops[0].awaitTermination(timeout, unit);
    }
}
