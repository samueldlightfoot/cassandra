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

import java.io.IOException;
import java.util.HashMap;
import java.util.Map;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import org.apache.cassandra.io.util.DataOutputBufferFixed;
import org.apache.cassandra.locator.InetAddressAndPort;
import org.apache.cassandra.tracing.Tracing;
import org.apache.cassandra.utils.NoSpamLogger;

import io.netty.channel.Channel;
import io.netty.util.concurrent.FastThreadLocal;

import static java.lang.Math.max;
import static java.util.concurrent.TimeUnit.MINUTES;
import static org.apache.cassandra.config.CassandraRelevantProperties.CQL_INTERNODE_LOOP_REPLIES;
import static org.apache.cassandra.net.OutboundConnections.LARGE_MESSAGE_THRESHOLD;

/**
 * Peers' loop connections that accept replies, by peer, on the loop each was accepted on. A read reply leaving loop i
 * for a peer goes back on that peer's loop-i connection, the one its request arrived on, so the connection carries
 * data both ways and each direction's acknowledgements ride on the other's messages.
 * <p>
 * Each map belongs to one loop thread: a channel registers on its own loop during the handshake, deregisters there
 * when it closes, and only that loop sends on it, so nothing is shared between threads.
 */
final class LoopReplies
{
    private static final Logger logger = LoggerFactory.getLogger(LoopReplies.class);
    private static final NoSpamLogger noSpamLogger = NoSpamLogger.getLogger(logger, 1, MINUTES);

    /** See {@code CQL_INTERNODE_LOOP_REPLIES}. Read once at startup. */
    static final boolean ENABLED = OutboundConnections.LOOP_CONNECTIONS && CQL_INTERNODE_LOOP_REPLIES.getBoolean();

    private static final FastThreadLocal<Map<InetAddressAndPort, ReplyChannel>> channels = new FastThreadLocal<>();

    private LoopReplies() {}

    /**
     * Replies written during one pass of the loop share a frame and one flush, sent by a task that runs when the pass
     * ends: under load they batch as a connection's own queue would, and alone they wait no longer than that queue's
     * delivery task.
     */
    private static final class ReplyChannel implements Runnable
    {
        /** A pass's replies beyond this go out in another frame, still flushed when the pass ends. */
        private static final int FRAME_CAPACITY = 16 << 10;

        final Channel channel;
        final FrameEncoder.PayloadAllocator allocator;
        final int version;

        private FrameEncoder.Payload pending;
        private int pendingMessages;
        private boolean flushScheduled;

        ReplyChannel(Channel channel, FrameEncoder.PayloadAllocator allocator, int version)
        {
            this.channel = channel;
            this.allocator = allocator;
            this.version = version;
        }

        /** @return false, having written nothing, if {@code message} must go another way */
        boolean send(Message<?> message, InetAddressAndPort peer) throws IOException
        {
            int size = message.serializedSize(version);
            if (size > LARGE_MESSAGE_THRESHOLD)
                return false;
            // Before taking a buffer or writing: a loop that rejects the task leaves the reply to the caller, not half-sent
            if (!flushScheduled)
            {
                channel.eventLoop().execute(this);
                flushScheduled = true;
            }

            if (pending != null && pending.remaining() < size)
            {
                if (pendingMessages > 0)
                    writePending();
                else
                    discardPending();
            }
            if (pending == null)
                pending = allocator.allocate(true, max(size, FRAME_CAPACITY));

            int written = pending.length();
            try
            {
                Tracing.instance.traceOutgoingMessage(message, size, peer);
                Message.serializer.serialize(message, new DataOutputBufferFixed(pending.buffer), version);
                // The peer splits the frame at each declared size: a wrong one would corrupt every later reply in it
                if (pending.length() != written + size)
                    throw new InvalidSerializedSizeException(message.verb(), size, pending.length() - written);
            }
            catch (Throwable t)
            {
                pending.trim(written);
                throw t;
            }
            pendingMessages++;
            return true;
        }

        /** Holds no reply: the only one written to it failed to serialize. */
        private void discardPending()
        {
            pending.release();
            pending = null;
        }

        private void writePending()
        {
            FrameEncoder.Payload payload = pending;
            int messages = pendingMessages;
            pending = null;
            pendingMessages = 0;
            if (!channel.isActive())
            {
                // The peer's read times out, as for any reply lost with its connection
                payload.release();
                return;
            }
            payload.finish();
            channel.write(payload, channel.voidPromise());
            OutboundConnections.recordFlush(true, ConnectionType.SMALL_MESSAGES, messages);
        }

        /** End of the pass: send what it wrote. */
        @Override
        public void run()
        {
            flushScheduled = false;
            if (pending != null && pendingMessages == 0)
                discardPending();
            if (pending != null)
                writePending();
            channel.flush();
        }
    }

    /**
     * Add {@code encoder} to an accepted loop connection's pipeline and send replies to {@code peer} on it from this
     * loop. Call on the channel's own loop.
     */
    static void register(InetAddressAndPort peer, Channel channel, FrameEncoder encoder, int version)
    {
        assert channel.eventLoop().inEventLoop();
        channel.pipeline().addLast("frameEncoder", encoder);
        ReplyChannel reply = new ReplyChannel(channel, encoder.allocator(), version);
        Map<InetAddressAndPort, ReplyChannel> map = channels.get();
        if (map == null)
            channels.set(map = new HashMap<>());
        map.put(peer, reply);
        Map<InetAddressAndPort, ReplyChannel> owner = map;
        // A reconnecting peer's new channel may already have replaced this one
        channel.closeFuture().addListener(f -> owner.remove(peer, reply));
    }

    static FrameEncoder encoder(OutboundConnectionSettings.Framing framing)
    {
        switch (framing)
        {
            case LZ4: return FrameEncoderLZ4.fastInstance;
            case CRC: return FrameEncoderCrc.instance;
            case UNPROTECTED: return FrameEncoderUnprotected.instance;
            default: throw new AssertionError(framing);
        }
    }

    static FrameDecoder decoder(OutboundConnectionSettings.Framing framing, BufferPoolAllocator allocator)
    {
        switch (framing)
        {
            case LZ4: return FrameDecoderLZ4.fast(allocator);
            case CRC: return FrameDecoderCrc.create(allocator);
            case UNPROTECTED: return new FrameDecoderUnprotected(allocator);
            default: throw new AssertionError(framing);
        }
    }

    /**
     * Send {@code message} on the current loop's connection from {@code peer}, if it has one that can take it now.
     * Never throws: a reply this cannot send is the caller's to send another way.
     *
     * @return true if the reply is queued to go when this pass of the loop ends
     */
    static boolean trySend(InetAddressAndPort peer, Message<?> message)
    {
        Map<InetAddressAndPort, ReplyChannel> map = channels.getIfExists();
        ReplyChannel reply = map == null ? null : map.get(peer);
        if (reply == null || !reply.channel.isActive() || !reply.channel.isWritable())
            return false;
        try
        {
            return reply.send(message, peer);
        }
        catch (Throwable t)
        {
            noSpamLogger.warn("Could not send {} back on {}'s loop connection; sending it on another connection", message.verb(), peer, t);
            return false;
        }
    }
}
