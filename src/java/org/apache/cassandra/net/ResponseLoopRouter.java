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

import java.util.concurrent.Executor;
import java.util.concurrent.TimeUnit;

import com.codahale.metrics.Counter;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import org.apache.cassandra.concurrent.ExecutorLocals;
import org.apache.cassandra.metrics.DefaultNameFactory;
import org.apache.cassandra.metrics.MessagingMetrics;
import org.apache.cassandra.tcm.ClusterMetadata;
import org.apache.cassandra.transport.InlineRequests;
import org.apache.cassandra.utils.NoSpamLogger;

import io.netty.util.concurrent.EventExecutor;

import static org.apache.cassandra.config.CassandraRelevantProperties.CQL_ASYNC_REQUESTS;
import static org.apache.cassandra.config.CassandraRelevantProperties.CQL_WRITE_RESPONSES_ON_LOOP;
import static org.apache.cassandra.metrics.CassandraMetricsRegistry.Metrics;

/**
 * Delivers a read or write response to the executor its callback names ({@link RequestCallback#responseExecutor}),
 * normally the native-transport event loop that decoded the client request, instead of {@code RequestResponseStage}.
 * The request then completes on that loop without another hand-off.
 *
 * <p>Only successful {@link Verb#READ_RSP} and {@link Verb#MUTATION_RSP} whose epoch is not ahead of ours qualify: a
 * failure or newer epoch can make {@link ResponseVerbHandler} fetch cluster metadata synchronously. Anything else,
 * and any error here, takes the stage as before, which is always correct.
 */
public final class ResponseLoopRouter
{
    private static final Logger logger = LoggerFactory.getLogger(ResponseLoopRouter.class);
    private static final NoSpamLogger noSpamLogger = NoSpamLogger.getLogger(logger, 1, TimeUnit.MINUTES);
    private static final DefaultNameFactory FACTORY = new DefaultNameFactory(MessagingMetrics.TYPE_NAME);

    /** Responses run on their callback's executor. */
    private static final Counter routed = Metrics.counter(FACTORY.createMetricName("ResponsesRoutedToRequestLoop"));
    /** Responses whose callback named an executor but went to the stage: a guard tripped or the executor refused. */
    private static final Counter fallbacks = Metrics.counter(FACTORY.createMetricName("ResponseLoopFallbacks"));
    /** Routed responses that arrived on their callback's own loop: no hand-off between threads. */
    private static final Counter ownLoop = Metrics.counter(FACTORY.createMetricName("ResponsesOnOwnLoop"));

    /** See {@code CQL_WRITE_RESPONSES_ON_LOOP}. Read once at startup. */
    public static final boolean WRITE_RESPONSES_ON_LOOP = CQL_WRITE_RESPONSES_ON_LOOP.getBoolean()
                                                          && CQL_ASYNC_REQUESTS.getBoolean();

    private static final boolean ENABLED = InlineRequests.QUORUM_INLINE_READS || WRITE_RESPONSES_ON_LOOP;

    private ResponseLoopRouter() {}

    public static long routedCount() { return routed.getCount(); }
    public static long fallbackCount() { return fallbacks.getCount(); }
    public static long ownLoopCount() { return ownLoop.getCount(); }

    /**
     * Runs {@code deliveryTask} on the executor that {@code message}'s callback names, carrying {@code locals}.
     *
     * @return false if the caller must dispatch to the verb's stage as before. Never throws.
     */
    public static boolean tryRoute(Message<?> message, ExecutorLocals locals, Runnable deliveryTask)
    {
        if (!ENABLED || (message.verb() != Verb.READ_RSP && message.verb() != Verb.MUTATION_RSP))
            return false;

        // Runs on an internode event loop, where a throw would close the connection
        try
        {
            // Peek only: the handler still removes the callback atomically, so an expiry in between is handled there
            RequestCallbacks.CallbackInfo info = MessagingService.instance().callbacks.get(message.id(), message.from());
            Executor executor = info == null ? null : info.callback.responseExecutor();
            if (executor == null)
                return false;

            if (message.isFailureResponse() || message.epoch().isAfter(ClusterMetadata.current().epoch))
                return fallback();

            if (executor instanceof EventExecutor && ((EventExecutor) executor).inEventLoop())
                ownLoop.inc();
            executor.execute(() -> {
                ExecutorLocals previous = locals.get();
                try
                {
                    deliveryTask.run();
                }
                finally
                {
                    previous.close();
                }
            });
            routed.inc();
            return true;
        }
        catch (Throwable t)
        {
            // Includes a refusal by a loop that is shutting down
            noSpamLogger.warn("Routing a response to its request loop failed; using the stage", t);
            return fallback();
        }
    }

    private static boolean fallback()
    {
        fallbacks.inc();
        return false;
    }
}
