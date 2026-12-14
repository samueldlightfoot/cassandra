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

import java.util.concurrent.TimeUnit;

import com.codahale.metrics.Counter;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import org.apache.cassandra.concurrent.ExecutorLocals;
import org.apache.cassandra.concurrent.Stage;
import org.apache.cassandra.config.Config;
import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.db.ColumnFamilyStore;
import org.apache.cassandra.db.Mutation;
import org.apache.cassandra.db.MutationShardRouting;
import org.apache.cassandra.db.WriteWouldBlockException;
import org.apache.cassandra.db.partitions.PartitionUpdate;
import org.apache.cassandra.metrics.DefaultNameFactory;
import org.apache.cassandra.metrics.MessagingMetrics;
import org.apache.cassandra.tcm.ClusterMetadata;
import org.apache.cassandra.transport.NativeLoops;
import org.apache.cassandra.utils.JVMStabilityInspector;
import org.apache.cassandra.utils.NoSpamLogger;

import io.netty.util.concurrent.EventExecutor;

import static org.apache.cassandra.metrics.CassandraMetricsRegistry.Metrics;

/**
 * Applies a peer's write (MUTATION_REQ) on the native-transport event loop it arrived on, over the peer's loop
 * connection, instead of {@code Stage.MUTATION}; the acknowledgement leaves from the same loop. Inside the apply,
 * {@link WriteWouldBlockException} moves anything that would wait to the stage.
 *
 * <p>Writes that arrive on the shared connections keep the stage: moving one onto a loop would add the cross-thread
 * wake-up that running on the arrival loop saves. Anything not proven safe on a loop takes the stage as before.
 */
public final class ReplicaWriteLoopRouter
{
    private static final Logger logger = LoggerFactory.getLogger(ReplicaWriteLoopRouter.class);
    private static final NoSpamLogger noSpamLogger = NoSpamLogger.getLogger(logger, 1, TimeUnit.MINUTES);
    private static final DefaultNameFactory FACTORY = new DefaultNameFactory(MessagingMetrics.TYPE_NAME);

    /** Only loop connections deliver writes on a loop. Read once at startup. */
    public static final boolean ENABLED = OutboundConnections.LOOP_WRITES && WriteWouldBlockException.ENABLED;

    private static final Counter routed = Metrics.counter(FACTORY.createMetricName("ReplicaWritesOnLoop"));
    /** Writes that arrived on a loop but that a guard sent to the stage, or whose hand-off to the loop failed. */
    private static final Counter fallbacks = Metrics.counter(FACTORY.createMetricName("ReplicaWriteLoopFallbacks"));

    private ReplicaWriteLoopRouter() {}

    public static long routedCount() { return routed.getCount(); }
    public static long fallbackCount() { return fallbacks.getCount(); }

    /**
     * Runs {@code deliveryTask} on the current event loop, inside a write scope, carrying {@code locals}.
     *
     * @return false if the caller must dispatch to the verb's stage as before. Never throws.
     */
    public static boolean tryRoute(Message<?> message, ExecutorLocals locals, Runnable deliveryTask)
    {
        // Exactly MUTATION_REQ: other verbs MutationVerbHandler serves (Paxos commits) are not covered
        if (!ENABLED || message.verb() != Verb.MUTATION_REQ)
            return false;

        // Runs on an internode event loop, where a throw would close the connection
        try
        {
            int arrival = NativeLoops.currentIndex();
            if (arrival < 0)
                return false;
            EventExecutor[] loops = NativeLoops.loops();
            if (arrival >= loops.length || !eligible(message))
                return fallback();

            // Queued, not run inside frame decoding: keeps the loop's other channels served and a failure away from
            // the connection
            loops[arrival].execute(() -> runOnLoop(locals, deliveryTask));
            routed.inc();
            return true;
        }
        catch (Throwable t)
        {
            // Includes a refusal by a loop that is shutting down
            noSpamLogger.warn("Routing a replica write to its event loop failed; using the stage", t);
            return fallback();
        }
    }

    /**
     * Each guard sends the write to the stage: forwarding sends to other replicas first; a newer epoch makes the
     * handler fetch metadata, blocking; shard routing applies elsewhere; batch and group commit logs wait for the disk;
     * CDC can refuse a write once its space fills; a view update takes locks and writes a batchlog. Checked against
     * the live schema for each write, and again inside the apply.
     */
    private static boolean eligible(Message<?> message)
    {
        if (!(message.payload instanceof Mutation)
            || message.forwardTo() != null
            || message.epoch().isAfter(ClusterMetadata.current().epoch)
            || MutationShardRouting.ROUTING_ENABLED
            || DatabaseDescriptor.getCommitLogSync() != Config.CommitLogSync.periodic
            || DatabaseDescriptor.isCDCEnabled())
            return false;

        Mutation mutation = (Mutation) message.payload;
        ColumnFamilyStore any = null;
        for (PartitionUpdate update : mutation.getPartitionUpdates())
        {
            ColumnFamilyStore cfs = ColumnFamilyStore.getIfExists(update.metadata().id);
            if (cfs == null || cfs.metadata().params.cdc || !cfs.writesMayRunOnLoop(cfs.getCurrentMemtable()))
                return false;
            any = cfs;
        }
        return any != null && !any.keyspace.viewManager.updatesAffectView(mutation, false);
    }

    /** Never throws: the loop also serves client connections. */
    private static void runOnLoop(ExecutorLocals locals, Runnable deliveryTask)
    {
        ExecutorLocals previous = locals.get();
        WriteWouldBlockException.enterScope();
        try
        {
            deliveryTask.run();
        }
        catch (Throwable t)
        {
            // The delivery already answered the coordinator with a failure, as on the stage
            JVMStabilityInspector.inspectThrowable(t);
            noSpamLogger.error("Replica write on an event loop failed", t);
        }
        finally
        {
            // Normally taken by the delivery itself. Left here, it may hold a write's op group open, so it must run
            WriteWouldBlockException.HandOff rest = WriteWouldBlockException.exitScope();
            if (rest != null)
                execute(rest);
            previous.close();
        }
    }

    private static void execute(WriteWouldBlockException.HandOff rest)
    {
        try
        {
            rest.execute(ExecutorLocals.current(), Stage.MUTATION, () -> {});
        }
        catch (Throwable t)
        {
            JVMStabilityInspector.inspectThrowable(t);
            noSpamLogger.error("Could not hand off the rest of a replica write", t);
        }
    }

    private static boolean fallback()
    {
        fallbacks.inc();
        return false;
    }
}
