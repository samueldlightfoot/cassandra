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

import java.nio.channels.ClosedChannelException;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.concurrent.ConcurrentMap;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReferenceArray;
import java.util.function.Consumer;
import java.util.function.Function;

import com.carrotsearch.hppc.ObjectObjectHashMap;
import com.codahale.metrics.Counter;
import com.codahale.metrics.Gauge;
import com.google.common.annotations.VisibleForTesting;
import com.google.common.collect.ImmutableList;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.locator.InetAddressAndPort;
import org.apache.cassandra.metrics.DefaultNameFactory;
import org.apache.cassandra.metrics.InternodeOutboundMetrics;
import org.apache.cassandra.metrics.MessagingMetrics;
import org.apache.cassandra.transport.NativeLoops;
import org.apache.cassandra.utils.NoSpamLogger;
import org.apache.cassandra.utils.concurrent.Condition;
import org.apache.cassandra.utils.concurrent.FutureCombiner;
import org.apache.cassandra.utils.concurrent.UncheckedInterruptedException;

import io.netty.channel.EventLoop;
import io.netty.util.concurrent.EventExecutor;
import io.netty.util.concurrent.Future; // checkstyle: permit this import
import io.netty.util.concurrent.SingleThreadEventExecutor;

import static java.lang.Math.max;
import static org.apache.cassandra.config.CassandraRelevantProperties.CQL_INTERNODE_LOOP_CONNECTIONS;
import static org.apache.cassandra.config.CassandraRelevantProperties.CQL_REPLICA_WRITES_ON_LOOP;
import static org.apache.cassandra.config.CassandraRelevantProperties.OTCP_LARGE_MESSAGE_THRESHOLD;
import static org.apache.cassandra.gms.Gossiper.instance;
import static org.apache.cassandra.metrics.CassandraMetricsRegistry.Metrics;
import static org.apache.cassandra.net.ConnectionType.LARGE_MESSAGES;
import static org.apache.cassandra.net.ConnectionType.SMALL_MESSAGES;
import static org.apache.cassandra.net.ConnectionType.URGENT_MESSAGES;
import static org.apache.cassandra.net.FrameEncoderCrc.HEADER_AND_TRAILER_LENGTH;
import static org.apache.cassandra.net.MessagingService.current_version;
import static org.apache.cassandra.net.ResourceLimits.Concurrent;
import static org.apache.cassandra.net.ResourceLimits.EndpointAndGlobal;
import static org.apache.cassandra.net.ResourceLimits.Limit;
import static org.apache.cassandra.utils.Clock.Global.nanoTime;
import static org.apache.cassandra.utils.concurrent.Condition.newOneTimeCondition;

/**
 * Groups a set of outbound connections to a given peer, and routes outgoing messages to the appropriate connection
 * (based upon message's type or size). Contains a {@link OutboundConnection} for each of the
 * {@link ConnectionType} types.
 */
public class OutboundConnections
{
    private static final Logger logger = LoggerFactory.getLogger(OutboundConnections.class);

    private static final int HEADER_LENGTH = 8  // magic number
                                            + 1  // token
                                            + 4  // compressed length
                                            + 4  // uncompressed length
                                            + 4; // checksum

    @VisibleForTesting
    public static final int LARGE_MESSAGE_THRESHOLD = OTCP_LARGE_MESSAGE_THRESHOLD.getInt()
    - max(max(HEADER_LENGTH, HEADER_AND_TRAILER_LENGTH), FrameEncoderLZ4.HEADER_AND_TRAILER_LENGTH);

    /** See {@code CQL_INTERNODE_LOOP_CONNECTIONS}. Read once at startup. */
    public static final boolean LOOP_CONNECTIONS = CQL_INTERNODE_LOOP_CONNECTIONS.getBoolean();
    /** See {@code CQL_REPLICA_WRITES_ON_LOOP}. Read once at startup. */
    public static final boolean LOOP_WRITES = LOOP_CONNECTIONS && CQL_REPLICA_WRITES_ON_LOOP.getBoolean();
    private static final long LOOP_CONNECT_RETRY_NANOS = TimeUnit.SECONDS.toNanos(1);

    private static final DefaultNameFactory FACTORY = new DefaultNameFactory(MessagingMetrics.TYPE_NAME);
    /** Requests and replies sent on the sending loop's own connection. */
    private static final Counter loopSends = Metrics.counter(FACTORY.createMetricName("LoopConnectionSends"));
    /** Replies sent back on the loop connection their request arrived on (see {@link LoopReplies}). */
    private static final Counter loopReplies = Metrics.counter(FACTORY.createMetricName("LoopConnectionReplies"));
    /** Requests and replies sent from a loop on the shared connections: the loop's connection was not established. */
    private static final Counter loopFallbacks = Metrics.counter(FACTORY.createMetricName("LoopConnectionFallbacks"));
    /**
     * Flushes, and messages in them, on loop connections and on the shared small-message connections. Messages per
     * flush shows how much batching one connection per loop gives up: each flush is a frame, a write, and a read on
     * the peer.
     */
    private static final Counter loopFlushes = Metrics.counter(FACTORY.createMetricName("LoopConnectionFlushes"));
    private static final Counter loopFlushedMessages = Metrics.counter(FACTORY.createMetricName("LoopConnectionFlushedMessages"));
    private static final Counter smallFlushes = Metrics.counter(FACTORY.createMetricName("SmallConnectionFlushes"));
    private static final Counter smallFlushedMessages = Metrics.counter(FACTORY.createMetricName("SmallConnectionFlushedMessages"));
    /** Messages dropped because a loop connection's queue share and its peer's reserve were both full. */
    private static final Counter loopOverloads = Metrics.counter(FACTORY.createMetricName("LoopConnectionOverloads"));
    /*
     * Work queued but not done, summed over the node: tasks waiting on the native-transport loops, messages and bytes
     * waiting on loop connections, and requests awaiting replies. Zero while no loops run, so reading them cannot
     * start messaging.
     */
    static
    {
        Metrics.register(FACTORY.createMetricName("LoopPendingTasks"), (Gauge<Long>) OutboundConnections::loopPendingTasks);
        Metrics.register(FACTORY.createMetricName("LoopConnectionPendingMessages"), (Gauge<Long>) () -> loopConnectionPending(false));
        Metrics.register(FACTORY.createMetricName("LoopConnectionPendingBytes"), (Gauge<Long>) () -> loopConnectionPending(true));
        Metrics.register(FACTORY.createMetricName("PendingCallbacks"), (Gauge<Long>) () -> NativeLoops.loops() == null ? 0L : MessagingService.instance().callbacks.size());
    }
    /** Loop connection attempts made from an unsteered source port, after steered ports repeatedly failed to bind. */
    private static final Counter loopSteerMisses = Metrics.counter(FACTORY.createMetricName("LoopConnectionSteerMisses"));

    private final Condition metricsReady = newOneTimeCondition();
    private volatile InternodeOutboundMetrics metrics;
    private final Limit reserveCapacity;
    private final EndpointAndGlobal reserveCapacityInBytes;

    private OutboundConnectionSettings template;
    public final OutboundConnection small;
    public final OutboundConnection large;
    public final OutboundConnection urgent;

    /** One small-message connection per native-transport loop, for the loops in use when it was built. */
    private static final class LoopConnections
    {
        final EventExecutor[] loops;
        final AtomicReferenceArray<OutboundConnection> connections;
        /** Per loop, when it may next try to connect; each entry is touched only by its own loop. */
        final long[] retryAt;

        LoopConnections(EventExecutor[] loops)
        {
            this.loops = loops;
            this.connections = new AtomicReferenceArray<>(loops.length);
            this.retryAt = new long[loops.length];
            Arrays.fill(retryAt, nanoTime());
        }
    }

    /** Null until a loop first sends to this peer, and again once closed with the loops. */
    private volatile LoopConnections loopConnections;
    /** Guarded by this. Once the peer's connections close no loop connection is created. */
    private boolean closed;

    private OutboundConnections(OutboundConnectionSettings template)
    {
        this.template = template = template.withDefaultReserveLimits();
        reserveCapacity = new Concurrent(template.applicationSendQueueReserveEndpointCapacityInBytes);
        reserveCapacityInBytes = new EndpointAndGlobal(reserveCapacity, template.applicationSendQueueReserveGlobalCapacityInBytes);
        this.small = new OutboundConnection(SMALL_MESSAGES, template, reserveCapacityInBytes);
        this.large = new OutboundConnection(LARGE_MESSAGES, template, reserveCapacityInBytes);
        this.urgent = new OutboundConnection(URGENT_MESSAGES, template, reserveCapacityInBytes);
    }

    /**
     * Select the appropriate connection for the provided message and use it to send the message.
     */
    public void enqueue(Message msg, ConnectionType type) throws ClosedChannelException
    {
        if (LOOP_CONNECTIONS && type == null && onLoopConnections(msg.verb()))
        {
            if ((msg.verb() == Verb.READ_RSP || msg.verb() == Verb.MUTATION_RSP) && LoopReplies.ENABLED && LoopReplies.trySend(template.to, msg))
            {
                loopReplies.inc();
                return;
            }
            OutboundConnection loop = loopConnectionFor(msg);
            if (loop != null)
            {
                try
                {
                    loop.enqueue(msg);
                    loopSends.inc();
                    return;
                }
                catch (ClosedChannelException e)
                {
                    // Its loop is shutting down. Only the shared connections decide that the peer is gone
                    loopFallbacks.inc();
                }
            }
        }
        connectionFor(msg, type).enqueue(msg);
    }

    private static boolean onLoopConnections(Verb verb)
    {
        return verb == Verb.READ_REQ || verb == Verb.READ_RSP
               || (LOOP_WRITES && (verb == Verb.MUTATION_REQ || verb == Verb.MUTATION_RSP));
    }

    /**
     * Never queues on a loop connection that is not established: one would hold the message through reconnect
     * backoff, and a restarting peer accepts on the shared connections first.
     *
     * @return the established connection owned by the current loop, or null to use the shared connections
     */
    private OutboundConnection loopConnectionFor(Message<?> msg)
    {
        int index = NativeLoops.currentIndex();
        if (index < 0 || connectionTypeFor(msg, null) != SMALL_MESSAGES)
            return null;

        LoopConnections current = loopConnections;
        if (current == null || current.loops != NativeLoops.loops())
            current = currentLoopConnections();
        if (current == null || index >= current.loops.length)
        {
            loopFallbacks.inc();
            return null;
        }

        OutboundConnection connection = current.connections.get(index);
        if (connection != null && connection.isConnected())
            return connection;

        loopFallbacks.inc();
        long now = nanoTime();
        if (now - current.retryAt[index] >= 0)
        {
            current.retryAt[index] = now + LOOP_CONNECT_RETRY_NANOS;
            if (connection == null)
                connection = createLoopConnection(current, index);
            if (connection != null)
                connection.connectIfIdle();
        }
        return null;
    }

    /** @return the loop connections for the running loops, or null if there are none or this peer is closed */
    private synchronized LoopConnections currentLoopConnections()
    {
        EventExecutor[] loops = NativeLoops.loops();
        if (closed || loops == null)
            return null;
        LoopConnections current = loopConnections;
        // Connections built for earlier loops were closed with them (closeLoopConnections)
        if (current == null || current.loops != loops)
            loopConnections = current = new LoopConnections(loops);
        return current;
    }

    private synchronized OutboundConnection createLoopConnection(LoopConnections current, int index)
    {
        if (closed || loopConnections != current)
            return null;
        OutboundConnection connection = current.connections.get(index);
        if (connection == null)
        {
            connection = new OutboundConnection(SMALL_MESSAGES, loopTemplate(template, current.loops.length),
                                                reserveCapacityInBytes, (EventLoop) current.loops[index], index, current.loops.length);
            current.connections.set(index, connection);
        }
        return connection;
    }

    /**
     * Loop connections go to the peer's loop-connection port. Each gets an equal share of one connection's queue, so the
     * peer's limits do not grow with the loop count.
     */
    private static OutboundConnectionSettings loopTemplate(OutboundConnectionSettings template, int loops)
    {
        Integer capacity = template.applicationSendQueueCapacityInBytes;
        int perConnection = capacity != null ? capacity : DatabaseDescriptor.getInternodeApplicationSendQueueCapacityInBytes();
        InetAddressAndPort connectTo = template.connectTo != null ? template.connectTo : template.to;
        return template.withApplicationSendQueueCapacityInBytes(max(1 << 10, perConnection / loops))
                       .withConnectTo(LoopListener.loopAddress(connectTo));
    }

    /**
     * Close the loop connections and stop creating them until the loops are registered again. The loops must outlive
     * their connections, so this runs before they shut down.
     */
    synchronized Future<Void> closeLoopConnections()
    {
        LoopConnections current = loopConnections;
        loopConnections = null;
        List<Future<Void>> closing = new ArrayList<>();
        if (current != null)
        {
            for (int i = 0; i < current.connections.length(); i++)
            {
                OutboundConnection connection = current.connections.get(i);
                if (connection != null)
                    closing.add(connection.close(true));
            }
        }
        return FutureCombiner.nettySuccessListener(closing);
    }

    private void forEachLoopConnection(Consumer<OutboundConnection> action)
    {
        LoopConnections current = loopConnections;
        if (current == null)
            return;
        for (int i = 0; i < current.connections.length(); i++)
        {
            OutboundConnection connection = current.connections.get(i);
            if (connection != null)
                action.accept(connection);
        }
    }

    static <K> OutboundConnections tryRegister(ConcurrentMap<K, OutboundConnections> in, K key, OutboundConnectionSettings settings)
    {
        OutboundConnections connections = in.get(key);
        if (connections == null)
        {
            connections = new OutboundConnections(settings);
            OutboundConnections existing = in.putIfAbsent(key, connections);

            if (existing == null)
            {
                connections.metrics = new InternodeOutboundMetrics(settings.to, connections);
                connections.metricsReady.signalAll();
            }
            else
            {
                connections.metricsReady.signalAll();
                connections.close(false);
                connections = existing;
            }
        }
        return connections;
    }

    /**
     * Reconnect to the peer using the given {@code addr}. Outstanding messages in each channel will be sent on the
     * current channel. Typically this function is used for something like EC2 public IP addresses which need to be used
     * for communication between EC2 regions.
     *
     * @param addr IP Address to use (and prefer) going forward for connecting to the peer
     */
    synchronized Future<Void> reconnectWithNewIp(InetAddressAndPort addr)
    {
        template = template.withConnectTo(addr);
        List<Future<Void>> reconnecting = new ArrayList<>(ImmutableList.of(urgent.reconnectWith(template),
                                                                                      small.reconnectWith(template),
                                                                                      large.reconnectWith(template)));
        LoopConnections current = loopConnections;
        if (current != null)
        {
            OutboundConnectionSettings loopTemplate = loopTemplate(template, current.loops.length);
            forEachLoopConnection(c -> reconnecting.add(c.reconnectWith(loopTemplate)));
        }
        return FutureCombiner.nettySuccessListener(reconnecting);
    }

    /**
     * Close the connections permanently
     *
     * @param flushQueues {@code true} if existing messages in the queue should be sent before closing.
     */
    synchronized Future<Void> scheduleClose(long time, TimeUnit unit, boolean flushQueues)
    {
        closed = true;
        // immediately release our metrics, so that if we need to re-open immediately we can safely register a new one
        releaseMetrics();
        return FutureCombiner.nettySuccessListener(
            apply(c -> c.scheduleClose(time, unit, flushQueues))
        );
    }

    /**
     * Close the connections permanently
     *
     * @param flushQueues {@code true} if existing messages in the queue should be sent before closing.
     */
    synchronized Future<Void> close(boolean flushQueues)
    {
        closed = true;
        // immediately release our metrics, so that if we need to re-open immediately we can safely register a new one
        releaseMetrics();
        return FutureCombiner.nettySuccessListener(
            apply(c -> c.close(flushQueues))
        );
    }

    private void releaseMetrics()
    {
        try
        {
            metricsReady.await();
        }
        catch (InterruptedException e)
        {
            throw new UncheckedInterruptedException(e);
        }

        if (metrics != null)
            metrics.release();
    }

    /**
     * Close each netty channel and its socket
     */
    void interrupt()
    {
        // must return a non-null value for ImmutableList.of()
        apply(OutboundConnection::interrupt);
    }

    /**
     * Apply the given function to each of the connections we are pooling, returning the results as a list
     */
    private <V> List<V> apply(Function<OutboundConnection, V> f)
    {
        ImmutableList.Builder<V> results = ImmutableList.builder();
        results.add(f.apply(urgent), f.apply(small), f.apply(large));
        forEachLoopConnection(c -> results.add(f.apply(c)));
        return results.build();
    }

    @VisibleForTesting
    OutboundConnection loopConnection(int index)
    {
        LoopConnections current = loopConnections;
        return current == null || index >= current.connections.length() ? null : current.connections.get(index);
    }

    public static long loopSendCount() { return loopSends.getCount(); }
    public static long loopReplyCount() { return loopReplies.getCount(); }
    public static long loopFallbackCount() { return loopFallbacks.getCount(); }
    public static long loopSteerMissCount() { return loopSteerMisses.getCount(); }

    static void recordSteerMiss()
    {
        loopSteerMisses.inc();
    }

    private static long loopPendingTasks()
    {
        EventExecutor[] loops = NativeLoops.loops();
        long sum = 0;
        if (loops != null)
            for (EventExecutor loop : loops)
                if (loop instanceof SingleThreadEventExecutor)
                    sum += ((SingleThreadEventExecutor) loop).pendingTasks();
        return sum;
    }

    private static long loopConnectionPending(boolean bytes)
    {
        if (NativeLoops.loops() == null)
            return 0;
        long sum = 0;
        for (OutboundConnections peer : MessagingService.instance().channelManagers.values())
        {
            LoopConnections current = peer.loopConnections;
            if (current == null)
                continue;
            for (int i = 0; i < current.connections.length(); i++)
            {
                OutboundConnection c = current.connections.get(i);
                if (c != null)
                    sum += bytes ? c.pendingBytes() : c.pendingCount();
            }
        }
        return sum;
    }

    static void recordLoopOverload()
    {
        loopOverloads.inc();
    }

    static void recordFlush(boolean loopConnection, ConnectionType type, int messages)
    {
        if (loopConnection)
        {
            loopFlushes.inc();
            loopFlushedMessages.inc(messages);
        }
        else if (type == SMALL_MESSAGES)
        {
            smallFlushes.inc();
            smallFlushedMessages.inc(messages);
        }
    }

    /** @return flushes and flushed messages on loop connections, then on the shared small-message connections */
    public static long[] flushCounts()
    {
        return new long[]{ loopFlushes.getCount(), loopFlushedMessages.getCount(), smallFlushes.getCount(), smallFlushedMessages.getCount() };
    }

    @VisibleForTesting
    OutboundConnection connectionFor(Message<?> message)
    {
        return connectionFor(message, null);
    }

    private OutboundConnection connectionFor(Message msg, ConnectionType forceConnection)
    {
        return connectionFor(connectionTypeFor(msg, forceConnection));
    }

    private static ConnectionType connectionTypeFor(Message<?> msg, ConnectionType specifyConnection)
    {
        if (specifyConnection != null)
            return specifyConnection;

        if (msg.serializedSize(current_version) > LARGE_MESSAGE_THRESHOLD)
        {
            if (msg.verb().priority == Verb.Priority.P0)
            {
                NoSpamLogger.log(logger, NoSpamLogger.Level.WARN, 1, TimeUnit.MINUTES,
                                 "Enqueued URGENT message which exceeds large message threshold");

                if (logger.isTraceEnabled())
                    logger.trace("{} message with size {} exceeded large message threshold {}",
                                 msg.verb(),
                                 msg.serializedSize(current_version),
                                 LARGE_MESSAGE_THRESHOLD);
            }

            return LARGE_MESSAGES;
        }

        if (msg.verb().priority == Verb.Priority.P0 || msg.header.hasFlag(MessageFlag.URGENT))
            return URGENT_MESSAGES;
        else
            return SMALL_MESSAGES;
    }

    @VisibleForTesting
    final OutboundConnection connectionFor(ConnectionType type)
    {
        switch (type)
        {
            case SMALL_MESSAGES:
                return small;
            case LARGE_MESSAGES:
                return large;
            case URGENT_MESSAGES:
                return urgent;
            default:
                throw new IllegalArgumentException("unsupported connection type: " + type);
        }
    }

    public long usingReserveBytes()
    {
        return reserveCapacity.using();
    }

    long expiredCallbacks()
    {
        return metrics.expiredCallbacks.getCount();
    }

    void incrementExpiredCallbackCount()
    {
        metrics.expiredCallbacks.mark();
    }

    OutboundConnectionSettings template()
    {
        return template;
    }

    private static class UnusedConnectionMonitor
    {
        UnusedConnectionMonitor(MessagingService messagingService)
        {
            this.messagingService = messagingService;
        }

        static class Counts
        {
            final long small, large, urgent;
            Counts(long small, long large, long urgent)
            {
                this.small = small;
                this.large = large;
                this.urgent = urgent;
            }
        }

        final MessagingService messagingService;
        ObjectObjectHashMap<InetAddressAndPort, Counts> prevEndpointToCounts = new ObjectObjectHashMap<>();

        private void closeUnusedSinceLastRun()
        {
            ObjectObjectHashMap<InetAddressAndPort, Counts> curEndpointToCounts = new ObjectObjectHashMap<>();
            for (OutboundConnections connections : messagingService.channelManagers.values())
            {
                Counts cur = new Counts(
                    connections.small.submittedCount(),
                    connections.large.submittedCount(),
                    connections.urgent.submittedCount()
                );
                curEndpointToCounts.put(connections.template.to, cur);

                Counts prev = prevEndpointToCounts.get(connections.template.to);
                if (prev == null)
                    continue;

                if (cur.small != prev.small && cur.large != prev.large && cur.urgent != prev.urgent)
                    continue;

                if (cur.small == prev.small && cur.large == prev.large && cur.urgent == prev.urgent
                    && !instance.isKnownEndpoint(connections.template.to))
                {
                    logger.info("Closing outbound connections to {}, as inactive and not known by Gossiper",
                                connections.template.to);
                    // close entirely if no traffic and the endpoint is unknown
                    messagingService.closeOutboundNow(connections);
                    continue;
                }

                if (cur.small == prev.small)
                    connections.small.interrupt();

                if (cur.large == prev.large)
                    connections.large.interrupt();

                if (cur.urgent == prev.urgent)
                    connections.urgent.interrupt();
            }

            prevEndpointToCounts = curEndpointToCounts;
        }
    }

    static void scheduleUnusedConnectionMonitoring(MessagingService messagingService, ScheduledExecutorService executor, long delay, TimeUnit units)
    {
        executor.scheduleWithFixedDelay(new UnusedConnectionMonitor(messagingService)::closeUnusedSinceLastRun, 0L, delay, units);
    }

    @VisibleForTesting
    static OutboundConnections unsafeCreate(OutboundConnectionSettings template)
    {
        OutboundConnections connections = new OutboundConnections(template);
        connections.metricsReady.signalAll();
        return connections;
    }

}
