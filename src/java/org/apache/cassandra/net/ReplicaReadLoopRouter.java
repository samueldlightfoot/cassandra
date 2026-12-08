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
import org.apache.cassandra.db.ColumnFamilyStore;
import org.apache.cassandra.db.SinglePartitionReadCommand;
import org.apache.cassandra.io.util.ReadWouldBlockException;
import org.apache.cassandra.metrics.DefaultNameFactory;
import org.apache.cassandra.metrics.MessagingMetrics;
import org.apache.cassandra.schema.SchemaConstants;
import org.apache.cassandra.schema.TableMetadata;
import org.apache.cassandra.service.reads.InlineReadHitRate;
import org.apache.cassandra.tcm.ClusterMetadata;
import org.apache.cassandra.transport.NativeLoops;
import org.apache.cassandra.utils.JVMStabilityInspector;
import org.apache.cassandra.utils.NoSpamLogger;

import io.netty.util.concurrent.EventExecutor;

import static org.apache.cassandra.config.CassandraRelevantProperties.CQL_REPLICA_READS_ON_LOOP;
import static org.apache.cassandra.metrics.CassandraMetricsRegistry.Metrics;

/**
 * Runs a peer's single-partition read (READ_REQ) on a native-transport event loop chosen by its partition key, instead
 * of {@code Stage.READ}: the read shares the loops' threads rather than waking a pool thread. A read that would block
 * on storage gives up and is redone on {@code Stage.READ} ({@code ReadCommandVerbHandler}).
 *
 * <p>Anything not proven safe on a loop takes the stage as before, which is always correct.
 */
public final class ReplicaReadLoopRouter
{
    private static final Logger logger = LoggerFactory.getLogger(ReplicaReadLoopRouter.class);
    private static final NoSpamLogger noSpamLogger = NoSpamLogger.getLogger(logger, 1, TimeUnit.MINUTES);
    private static final DefaultNameFactory FACTORY = new DefaultNameFactory(MessagingMetrics.TYPE_NAME);

    /** Without give-up a read that misses the cache would block the loop on disk. Read once at startup. */
    public static final boolean ENABLED = CQL_REPLICA_READS_ON_LOOP.getBoolean() && ReadWouldBlockException.ENABLED;

    private static final Counter routed = Metrics.counter(FACTORY.createMetricName("ReplicaReadsOnLoop"));
    /** Of those, reads run on the loop they arrived on, over a peer's loop connection. */
    private static final Counter onArrivalLoop = Metrics.counter(FACTORY.createMetricName("ReplicaReadsOnArrivalLoop"));
    /** Reads sent to the stage up front because their table's recent reads mostly gave up. */
    private static final Counter skipped = Metrics.counter(FACTORY.createMetricName("ReplicaReadsSkipped"));
    /** Reads that started on a loop and were redone on the stage. */
    private static final Counter gaveUp = Metrics.counter(FACTORY.createMetricName("ReplicaReadsGaveUp"));
    /** Reads a guard sent to the stage, or whose hand-off to a loop failed. */
    private static final Counter fallbacks = Metrics.counter(FACTORY.createMetricName("ReplicaReadLoopFallbacks"));

    private ReplicaReadLoopRouter() {}

    public static long routedCount() { return routed.getCount(); }
    public static long arrivalLoopCount() { return onArrivalLoop.getCount(); }
    public static long skippedCount() { return skipped.getCount(); }
    public static long gaveUpCount() { return gaveUp.getCount(); }
    public static long fallbackCount() { return fallbacks.getCount(); }

    public static void recordGiveUp()
    {
        gaveUp.inc();
    }

    /**
     * Runs {@code deliveryTask} on the event loop that owns {@code message}'s partition, carrying {@code locals}.
     *
     * @return false if the caller must dispatch to the verb's stage as before. Never throws.
     */
    public static boolean tryRoute(Message<?> message, ExecutorLocals locals, Runnable deliveryTask)
    {
        if (!ENABLED || message.verb() != Verb.READ_REQ)
            return false;

        // Runs on an internode event loop, where a throw would close the connection
        try
        {
            if (!(message.payload instanceof SinglePartitionReadCommand))
                return fallback();
            SinglePartitionReadCommand read = (SinglePartitionReadCommand) message.payload;
            TableMetadata table = read.metadata();
            // Each sends the read to the stage: a newer epoch makes the handler fetch metadata, blocking; an index
            // search can run long; local-system tables are control-plane reads; repaired-data tracking is not
            // covered by give-up. Tables whose reads keep giving up (uncached or mmapped files) are skipped below.
            if (message.epoch().isAfter(ClusterMetadata.current().epoch)
                || read.indexQueryPlan() != null
                || SchemaConstants.isLocalSystemKeyspace(table.keyspace)
                || table.isVirtual()
                || message.trackRepairedData())
                return fallback();

            EventExecutor[] loops = NativeLoops.loops();
            if (loops == null || loops.length == 0)
                return fallback();

            ColumnFamilyStore cfs = ColumnFamilyStore.getIfExists(table);
            InlineReadHitRate hits = cfs == null ? null : cfs.inlineReadHitRate;
            if (hits != null && !hits.shouldAttempt())
            {
                skipped.inc();
                return false;
            }

            // A read that arrived on a loop stays there; queueing it, not running it inside frame decoding, keeps the
            // loop's other channels served and keeps a failure away from the connection
            int arrival = NativeLoops.currentIndex();
            EventExecutor loop = arrival >= 0 && arrival < loops.length ? loops[arrival]
                                                                       : loops[Math.floorMod(read.partitionKey().hashCode(), loops.length)];
            loop.execute(() -> runOnLoop(locals, deliveryTask, hits));
            routed.inc();
            if (loop.inEventLoop())
                onArrivalLoop.inc();
            return true;
        }
        catch (Throwable t)
        {
            // Includes a refusal by a loop that is shutting down
            noSpamLogger.warn("Routing a replica read to an event loop failed; using the stage", t);
            return fallback();
        }
    }

    /** Never throws: the loop also serves client connections. */
    private static void runOnLoop(ExecutorLocals locals, Runnable deliveryTask, InlineReadHitRate hits)
    {
        ExecutorLocals previous = locals.get();
        ReadWouldBlockException.enterScope();
        try
        {
            deliveryTask.run();
            if (hits != null)
                hits.record(!ReadWouldBlockException.gaveUp());
        }
        catch (Throwable t)
        {
            // The delivery already answered the coordinator with a failure, as on the stage
            JVMStabilityInspector.inspectThrowable(t);
            noSpamLogger.error("Replica read on an event loop failed", t);
        }
        finally
        {
            ReadWouldBlockException.exitScope();
            previous.close();
        }
    }

    private static boolean fallback()
    {
        fallbacks.inc();
        return false;
    }
}
