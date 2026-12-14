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
package org.apache.cassandra.db;

import java.util.Map;
import java.util.OptionalInt;

import org.apache.cassandra.concurrent.ShardExecutors;
import org.apache.cassandra.exceptions.RetryOnDifferentSystemException;
import org.apache.cassandra.exceptions.WriteTimeoutException;
import org.apache.cassandra.locator.InetAddressAndPort;
import org.apache.cassandra.net.ForwardingInfo;
import org.apache.cassandra.net.Message;
import org.apache.cassandra.net.MessagingService;
import org.apache.cassandra.net.ParamType;
import org.apache.cassandra.tracing.Tracing;

import static java.util.concurrent.TimeUnit.NANOSECONDS;
import static org.apache.cassandra.db.commitlog.CommitLogSegment.ENTRY_OVERHEAD_SIZE;
import static org.apache.cassandra.utils.MonotonicClock.Global.approxTime;

public class MutationVerbHandler extends AbstractMutationVerbHandler<Mutation>
{
    public static final MutationVerbHandler instance = new MutationVerbHandler();

    private void respond(Message<?> respondTo, InetAddressAndPort respondToAddress, Map<ParamType, Object> params)
    {
        Tracing.trace("Enqueuing response to {}", respondToAddress);
        Message<?> response = respondTo.emptyResponse();
        if (!params.isEmpty())
            response = response.withParams(params);
        MessagingService.instance().send(response, respondToAddress);
    }

    private void failed()
    {
        Tracing.trace("Payload application resulted in WriteTimeout, not replying");
    }

    public void doVerb(Message<Mutation> message)
    {
        if (approxTime.now() > message.expiresAtNanos())
        {
            Tracing.trace("Discarding mutation from {} (timed out)", message.from());
            MessagingService.instance().metrics.recordDroppedMessage(message, message.elapsedSinceCreated(NANOSECONDS), NANOSECONDS);
            return;
        }

        MessageParams.reset();
        message.payload.validateSize(MessagingService.current_version, ENTRY_OVERHEAD_SIZE);
        WriteThresholds.checkWriteThresholds(message.payload);

        ForwardingInfo forwardTo = message.forwardTo();
        if (forwardTo != null)
            forwardToLocalNodes(message, forwardTo);

        InetAddressAndPort respondToAddress = message.respondTo();
        try
        {
            processMessage(message, respondToAddress);
        }
        catch (WriteTimeoutException wto)
        {
            failed();
        }
    }

    protected void applyMutation(Message<Mutation> message, InetAddressAndPort respondToAddress)
    {
        Map<ParamType, Object> params = MessageParams.capture();
        Mutation mutation = message.payload;
        Runnable apply = () -> mutation.applyFuture().addCallback(o -> respond(message, respondToAddress, params), wto -> failed());

        if (WriteWouldBlockException.inScope())
        {
            applyOnLoop(message, apply);
            return;
        }

        // Apply on the mutation's shard executor when routing is on and it is routable; otherwise apply
        // on the current (mutation stage) thread as before. The ack callback runs on the applying thread
        // either way, which is safe: MessageParams were captured above, before the apply.
        ShardExecutors shards = MutationShardRouting.ROUTING_ENABLED ? ShardExecutors.instance() : null;
        if (shards != null)
        {
            OptionalInt shardId = MutationShardRouting.route(mutation);
            if (shardId.isPresent())
            {
                // Under inbound shard dispatch this doVerb already runs on the owning shard thread;
                // apply inline rather than re-enqueue onto that same shard's queue (a self-wake).
                if (ShardExecutors.currentThreadIsOwnerOf(shardId.getAsInt()))
                    apply.run();
                else
                    shards.execute(shardId.getAsInt(), apply);
                return;
            }
        }
        apply.run();
    }

    /**
     * Applies on this event loop, handing off whatever would wait: the whole apply, to the stage, if nothing is written
     * yet, else the rest of it. Only the apply moves, never the verb: forwarding and checks are not repeated.
     */
    private void applyOnLoop(Message<Mutation> message, Runnable apply)
    {
        try
        {
            apply.run();
        }
        catch (WriteWouldBlockException e)
        {
            e.countGiveUp();
            WriteWouldBlockException.handOff(() -> applyOffLoop(message, apply));
            return;
        }
        WriteWouldBlockException.HandOff rest = WriteWouldBlockException.takeHandOff();
        if (rest != null)
            WriteWouldBlockException.handOff(rest.wrap(r -> () -> applyOffLoop(message, r)));
    }

    /** Answers a failure as {@code doVerb}, {@code processMessage} and {@code InboundSink} would have on the stage. */
    private void applyOffLoop(Message<Mutation> message, Runnable apply)
    {
        try
        {
            apply.run();
        }
        catch (WriteTimeoutException wto)
        {
            failed();
        }
        catch (RetryOnDifferentSystemException e)
        {
            respondRetryOnDifferentSystem(message);
        }
        catch (Throwable t)
        {
            MessagingService.instance().inboundSink.fail(message.header, t);
            throw t;
        }
    }

    private static void forwardToLocalNodes(Message<Mutation> originalMessage, ForwardingInfo forwardTo)
    {
        Message.Builder<Mutation> builder =
            Message.builder(originalMessage)
                   .withParam(ParamType.RESPOND_TO, originalMessage.from())
                   .withoutParam(ParamType.FORWARD_TO);

        // reuse the same Message if all ids are identical (as they will be for 4.0+ node originated messages)
        Message<Mutation> message = builder.build();

        forwardTo.forEach((id, target) ->
        {
            Tracing.trace("Enqueuing forwarded write to {}", target);
            MessagingService.instance().send(message, target);
        });
    }
}
