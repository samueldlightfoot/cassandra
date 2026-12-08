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

import com.google.common.collect.ImmutableList;

import org.apache.cassandra.locator.InetAddressAndPort;
import org.apache.cassandra.utils.FBUtilities;
import org.apache.cassandra.utils.concurrent.FutureCombiner;

import io.netty.channel.Channel;
import io.netty.channel.group.ChannelGroup;
import io.netty.channel.group.DefaultChannelGroup;
import io.netty.util.concurrent.EventExecutor;
import io.netty.util.concurrent.Future; // checkstyle: permit this import
import io.netty.util.concurrent.GlobalEventExecutor;

import static org.apache.cassandra.config.CassandraRelevantProperties.CQL_INTERNODE_LOOP_PORT;

/**
 * Accepts peers' native-transport loop connections, each on the loop its source port names. Open only while the loops
 * run: a peer whose connect is refused sends on its shared connections.
 */
final class LoopListener
{
    /** See {@code CQL_INTERNODE_LOOP_PORT}. Read once at startup. */
    static final int PORT = CQL_INTERNODE_LOOP_PORT.getInt();

    private final Channel listen;
    private final ChannelGroup connections;

    private LoopListener(Channel listen, ChannelGroup connections)
    {
        this.listen = listen;
        this.connections = connections;
    }

    /** @param template messaging's inbound settings with defaults applied; only the bind address changes */
    static LoopListener open(InboundConnectionSettings template, EventExecutor[] loops)
    {
        InboundConnectionSettings settings = template.withBindAddress(InetAddressAndPort.getByAddressOverrideDefaults(FBUtilities.getJustLocalAddress(), PORT));
        ChannelGroup connections = new DefaultChannelGroup("loop-connections", GlobalEventExecutor.INSTANCE);
        Channel listen = InboundConnectionInitiator.bindLoopListener(settings, connections, loops).channel();
        return new LoopListener(listen, connections);
    }

    /** Stop listening and close every accepted connection. */
    Future<Void> close()
    {
        return FutureCombiner.nettySuccessListener(ImmutableList.of(listen.close(), connections.close()));
    }

    /** @return {@code to} at the loop-connection port */
    static InetAddressAndPort loopAddress(InetAddressAndPort to)
    {
        return InetAddressAndPort.getByAddressOverrideDefaults(to.getAddress(), PORT);
    }
}
