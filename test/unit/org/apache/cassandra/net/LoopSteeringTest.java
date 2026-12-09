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

import java.net.InetAddress;
import java.net.InetSocketAddress;
import java.net.ServerSocket;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.TimeUnit;

import org.junit.BeforeClass;
import org.junit.Test;

import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.utils.FBUtilities;

import io.netty.bootstrap.Bootstrap;
import io.netty.bootstrap.ServerBootstrap;
import io.netty.buffer.ByteBuf;
import io.netty.channel.Channel;
import io.netty.channel.ChannelFuture;
import io.netty.channel.ChannelInboundHandlerAdapter;
import io.netty.channel.ChannelInitializer;
import io.netty.channel.EventLoop;
import io.netty.channel.EventLoopGroup;
import io.netty.channel.ServerChannel;
import io.netty.channel.embedded.EmbeddedChannel;
import io.netty.channel.epoll.Epoll;
import io.netty.channel.epoll.EpollEventLoopGroup;
import io.netty.channel.epoll.EpollServerSocketChannel;
import io.netty.channel.epoll.EpollSocketChannel;
import io.netty.channel.nio.NioEventLoopGroup;
import io.netty.channel.socket.SocketChannel;
import io.netty.channel.socket.nio.NioServerSocketChannel;
import io.netty.channel.socket.nio.NioSocketChannel;
import io.netty.util.concurrent.EventExecutor;

import static org.apache.cassandra.net.MessagingService.current_version;
import static org.apache.cassandra.net.MessagingService.minimum_version;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertSame;
import static org.junit.Assert.assertTrue;

/**
 * A loop connection's source port names the sending loop, and the listener places the channel on that loop. Socket
 * tests run on every transport available: NIO everywhere, and epoll, which production uses, on Linux.
 */
public class LoopSteeringTest
{
    private static final InetAddress LOCALHOST = InetAddress.getLoopbackAddress();

    private enum Transport
    {
        NIO(NioServerSocketChannel.class, NioSocketChannel.class),
        EPOLL(EpollServerSocketChannel.class, EpollSocketChannel.class);

        final Class<? extends ServerChannel> server;
        final Class<? extends Channel> client;

        Transport(Class<? extends ServerChannel> server, Class<? extends Channel> client)
        {
            this.server = server;
            this.client = client;
        }

        EventLoopGroup group(int threads)
        {
            return this == NIO ? new NioEventLoopGroup(threads) : new EpollEventLoopGroup(threads);
        }

        static List<Transport> available()
        {
            // Without this, a Linux run that lost epoll would test only NIO and still pass
            if (FBUtilities.isLinux)
                assertTrue("epoll must be available on Linux", Epoll.isAvailable());
            List<Transport> available = new ArrayList<>();
            available.add(NIO);
            if (Epoll.isAvailable())
                available.add(EPOLL);
            return available;
        }
    }

    @BeforeClass
    public static void before()
    {
        DatabaseDescriptor.daemonInitialization();
    }

    @Test
    public void steeredPortsCarryTheLoopIndexAndStayInRange()
    {
        for (int count : new int[]{ 1, 3, 28, 64 })
        {
            for (int index = 0; index < count; index++)
            {
                for (int i = 0; i < 50; i++)
                {
                    int port = LoopSteeringGroup.steeredPort(index, count);
                    assertEquals(index, port % count);
                    assertTrue(port >= 49152 && port <= 65535);
                }
            }
        }
    }

    @Test
    public void anAcceptedChannelRegistersOnTheLoopItsSourcePortNames() throws Exception
    {
        for (Transport transport : Transport.available())
            anAcceptedChannelRegistersOnTheLoopItsSourcePortNames(transport);
    }

    private static void anAcceptedChannelRegistersOnTheLoopItsSourcePortNames(Transport transport) throws Exception
    {
        EventLoopGroup acceptor = transport.group(1), loopGroup = transport.group(3), clients = transport.group(1);
        try
        {
            EventExecutor[] loops = new EventExecutor[3];
            int n = 0;
            for (EventExecutor loop : loopGroup)
                loops[n++] = loop;

            Map<Integer, EventLoop> landed = new ConcurrentHashMap<>();
            Channel server = new ServerBootstrap().group(acceptor, new LoopSteeringGroup(loops))
                                                  .channel(transport.server)
                                                  .childHandler(new ChannelInitializer<SocketChannel>()
                                                  {
                                                      protected void initChannel(SocketChannel channel)
                                                      {
                                                          landed.put(channel.remoteAddress().getPort(), channel.eventLoop());
                                                      }
                                                  })
                                                  .bind(LOCALHOST, 0).sync().channel();

            for (int index = 0; index < loops.length; index++)
            {
                int port = connectFrom(transport, clients, index, loops.length, server);
                long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(10);
                while (!landed.containsKey(port) && System.nanoTime() < deadline)
                    Thread.sleep(10);
                assertSame(transport + " connection from loop " + index, loops[index], landed.get(port));
            }
            server.close().sync();
        }
        finally
        {
            acceptor.shutdownGracefully(0, 1, TimeUnit.SECONDS);
            loopGroup.shutdownGracefully(0, 1, TimeUnit.SECONDS);
            clients.shutdownGracefully(0, 1, TimeUnit.SECONDS);
        }
    }

    /** @return the source port of a new connection that names loop {@code index}, retrying if a port is taken */
    private static int connectFrom(Transport transport, EventLoopGroup clients, int index, int count, Channel server) throws InterruptedException
    {
        for (int attempt = 0; ; attempt++)
        {
            int port = LoopSteeringGroup.steeredPort(index, count);
            ChannelFuture connected = new Bootstrap().group(clients)
                                                     .channel(transport.client)
                                                     .handler(new ChannelInboundHandlerAdapter())
                                                     .localAddress(LOCALHOST, port)
                                                     .connect(server.localAddress())
                                                     .await();
            if (connected.isSuccess())
                return port;
            if (attempt == 5)
                throw new AssertionError("could not bind a steered port", connected.cause());
        }
    }

    @Test
    public void aTakenSourcePortIsABindFailure() throws Exception
    {
        for (Transport transport : Transport.available())
            aTakenSourcePortIsABindFailure(transport);
    }

    private static void aTakenSourcePortIsABindFailure(Transport transport) throws Exception
    {
        EventLoopGroup clients = transport.group(1);
        try (ServerSocket taken = new ServerSocket(0, 1, LOCALHOST);
             ServerSocket target = new ServerSocket(0, 1, LOCALHOST))
        {
            ChannelFuture connected = new Bootstrap().group(clients)
                                                     .channel(transport.client)
                                                     .handler(new ChannelInboundHandlerAdapter())
                                                     .localAddress(LOCALHOST, taken.getLocalPort())
                                                     .connect(new InetSocketAddress(LOCALHOST, target.getLocalPort()))
                                                     .await();
            assertFalse(transport + " connected from a taken port", connected.isSuccess());
            assertTrue(transport + ": " + connected.cause(), OutboundConnection.isBindFailure(connected.cause()));
        }
        finally
        {
            clients.shutdownGracefully(0, 1, TimeUnit.SECONDS);
        }
    }

    @Test
    public void theLoopPortRefusesAllButSmallMessaging()
    {
        for (ConnectionType type : new ConnectionType[]{ ConnectionType.LARGE_MESSAGES, ConnectionType.URGENT_MESSAGES, ConnectionType.STREAMING })
        {
            InboundConnectionSettings settings = new InboundConnectionSettings().withBindAddress(FBUtilities.getLocalAddressAndPort())
                                                                                .withDefaults();
            EmbeddedChannel channel = new EmbeddedChannel(new InboundConnectionInitiator.Handler(settings, 2));
            HandshakeProtocol.Initiate initiate = new HandshakeProtocol.Initiate(new AcceptVersions(minimum_version, current_version),
                                                                                 type, OutboundConnectionSettings.Framing.CRC,
                                                                                 FBUtilities.getBroadcastAddressAndPort());
            channel.writeInbound(initiate.encode());
            channel.runPendingTasks();
            assertFalse(type + " connection refused", channel.isOpen());
        }
    }

    @Test
    public void theReplyBitSurvivesTheHandshakeWithoutDisturbingTheRest() throws Exception
    {
        for (OutboundConnectionSettings.Framing framing : OutboundConnectionSettings.Framing.values())
        {
            for (boolean replies : new boolean[]{ false, true })
            {
                HandshakeProtocol.Initiate sent = new HandshakeProtocol.Initiate(new AcceptVersions(minimum_version, current_version),
                                                                                 ConnectionType.SMALL_MESSAGES, framing,
                                                                                 FBUtilities.getBroadcastAddressAndPort(), replies);
                ByteBuf encoded = sent.encode();
                try
                {
                    HandshakeProtocol.Initiate received = HandshakeProtocol.Initiate.maybeDecode(encoded);
                    assertEquals(sent, received);
                    assertEquals(replies, received.replies);
                    assertEquals(framing, received.framing);
                    assertEquals(ConnectionType.SMALL_MESSAGES, received.type);
                }
                finally
                {
                    encoded.release();
                }
            }
        }
    }
}
