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
package org.apache.cassandra.service;

import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.Executor;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.ScheduledFuture;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicIntegerFieldUpdater;
import java.util.concurrent.atomic.AtomicReferenceFieldUpdater;
import java.util.function.Function;
import java.util.function.Supplier;

import javax.annotation.Nullable;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import org.apache.cassandra.concurrent.ScheduledExecutors;
import org.apache.cassandra.db.ColumnFamilyStore;
import org.apache.cassandra.db.ConsistencyLevel;
import org.apache.cassandra.db.IMutation;
import org.apache.cassandra.db.Mutation;
import org.apache.cassandra.db.WriteType;
import org.apache.cassandra.exceptions.CoordinatorBehindException;
import org.apache.cassandra.exceptions.RequestFailure;
import org.apache.cassandra.exceptions.RequestFailureReason;
import org.apache.cassandra.exceptions.RetryOnDifferentSystemException;
import org.apache.cassandra.exceptions.WriteFailureException;
import org.apache.cassandra.exceptions.WriteTimeoutException;
import org.apache.cassandra.locator.EndpointsForToken;
import org.apache.cassandra.locator.InetAddressAndPort;
import org.apache.cassandra.locator.ReplicaPlan;
import org.apache.cassandra.locator.ReplicaPlan.ForWrite;
import org.apache.cassandra.net.Message;
import org.apache.cassandra.net.RequestCallback;
import org.apache.cassandra.service.writes.thresholds.CoordinatorWriteWarnings;
import org.apache.cassandra.service.writes.thresholds.WriteWarningContext;
import org.apache.cassandra.service.writes.thresholds.WriteWarningsSnapshot;
import org.apache.cassandra.tcm.ClusterMetadata;
import org.apache.cassandra.transport.Dispatcher;
import org.apache.cassandra.utils.concurrent.AsyncPromise;
import org.apache.cassandra.utils.concurrent.Future;
import org.apache.cassandra.utils.concurrent.ImmediateFuture;
import org.apache.cassandra.utils.concurrent.UncheckedInterruptedException;

import static com.google.common.collect.ImmutableMap.toImmutableMap;
import static java.lang.Long.MAX_VALUE;
import static java.lang.Math.min;
import static java.util.concurrent.TimeUnit.MICROSECONDS;
import static java.util.concurrent.TimeUnit.NANOSECONDS;
import static java.util.stream.Collectors.toList;
import static org.apache.cassandra.config.DatabaseDescriptor.getCounterWriteRpcTimeout;
import static org.apache.cassandra.config.DatabaseDescriptor.getWriteRpcTimeout;
import static org.apache.cassandra.db.WriteType.COUNTER;
import static org.apache.cassandra.exceptions.RequestFailureReason.COORDINATOR_BEHIND;
import static org.apache.cassandra.exceptions.RequestFailureReason.RETRY_ON_DIFFERENT_TRANSACTION_SYSTEM;
import static org.apache.cassandra.locator.Replicas.countInOurDc;
import static org.apache.cassandra.schema.Schema.instance;
import static org.apache.cassandra.service.StorageProxy.WritePerformer;
import static org.apache.cassandra.utils.Clock.Global.nanoTime;

public abstract class AbstractWriteResponseHandler<T> implements RequestCallback<T>
{
    protected static final Logger logger = LoggerFactory.getLogger(AbstractWriteResponseHandler.class);

    //Count down until all responses and expirations have occured before deciding whether the ideal CL was reached.
    private AtomicInteger responsesAndExpirations;
    // Completed once the write reaches a terminal state. A successful completion means "a decision was
    // reached" (CL met or too many failures), NOT that the write succeeded — the typed verdict comes from
    // checkOutcome(), so consumers must call it rather than treating isSuccess() as write-ok.
    private final AsyncPromise<Void> writeResult = new AsyncPromise<>();
    protected final ReplicaPlan.ForWrite replicaPlan;

    protected final Runnable callback;
    protected final WriteType writeType;
    private static final AtomicIntegerFieldUpdater<AbstractWriteResponseHandler> failuresUpdater =
        AtomicIntegerFieldUpdater.newUpdater(AbstractWriteResponseHandler.class, "failures");
    private volatile int failures = 0;
    private static final AtomicIntegerFieldUpdater<AbstractWriteResponseHandler> alreadyHintedForRetryOnDifferentSystemUpdater =
        AtomicIntegerFieldUpdater.newUpdater(AbstractWriteResponseHandler.class, "alreadyHintedForRetryOnDifferentSystem");
    // Only write a hint to be applied as a transaction once
    private volatile int alreadyHintedForRetryOnDifferentSystem = 0;
    private volatile Map<InetAddressAndPort, RequestFailureReason> failureReasonByEndpoint;
    private final Dispatcher.RequestTime requestTime;
    private @Nullable final Supplier<Mutation> hintOnFailure;
    private volatile WriteWarningContext warningContext;
    private volatile Executor responseExecutor;
    private static final AtomicReferenceFieldUpdater<AbstractWriteResponseHandler, WriteWarningContext> warningsUpdater =
        AtomicReferenceFieldUpdater.newUpdater(AbstractWriteResponseHandler.class, WriteWarningContext.class, "warningContext");

    /**
      * Delegate to another WriteResponseHandler or possibly this one to track if the ideal consistency level was reached.
      * Will be set to null if ideal CL was not configured
      * Will be set to an AWRH delegate if ideal CL was configured
      * Will be same as "this" if this AWRH is the ideal consistency level
      */
    private AbstractWriteResponseHandler idealCLDelegate;

    /**
     * We don't want to increment the writeFailedIdealCL if we didn't achieve the original requested CL
     */
    private boolean requestedCLAchieved = false;

    /**
     * @param callback           A callback to be called when the write is successful.
     * @param hintOnFailure
     * @param requestTime
     */
    protected AbstractWriteResponseHandler(ForWrite replicaPlan, Runnable callback, WriteType writeType,
                                           Supplier<Mutation> hintOnFailure, Dispatcher.RequestTime requestTime)
    {
        this.replicaPlan = replicaPlan;
        this.callback = callback;
        this.writeType = writeType;
        this.hintOnFailure = hintOnFailure;
        this.requestTime = requestTime;
    }

    public void get() throws WriteTimeoutException, WriteFailureException, RetryOnDifferentSystemException
    {
        long timeoutNanos = currentTimeoutNanos();

        boolean signaled;
        try
        {
            signaled = writeResult.await(timeoutNanos, NANOSECONDS);
        }
        catch (InterruptedException e)
        {
            throw new UncheckedInterruptedException(e);
        }

        if (!signaled)
            throwTimeout();

        checkOutcome();
    }

    /**
     * The write's terminal completion, for callers that consume the result asynchronously instead of
     * parking in {@link #get()}. Completed by {@link #signal()}; a successful completion means the write
     * reached a terminal state — run {@link #checkOutcome()} for the typed verdict.
     */
    public Future<Void> writeResult()
    {
        return writeResult;
    }

    /**
     * The write's outcome as a future, for async consumers that must not park in {@link #get()}. It
     * completes successfully once the write is terminal and {@link #computeVerdict()} passes, or fails
     * with the typed write exception. A scheduled timer on the request's executor enforces the write
     * deadline, failing the future with the same {@link WriteTimeoutException} {@code get()} would
     * throw — {@code writeResult} itself is left untouched (never fails, no self-timeout), so the
     * speculative-retry await and ideal-CL bookkeeping keyed off it are unaffected.
     *
     * @param writeWarnings the request's {@link CoordinatorWriteWarnings#share shared} warnings, which a success
     *                      updates as {@code get()} updates the thread's; null to drop them
     */
    public Future<Void> outcome(@Nullable Object writeWarnings)
    {
        // Fast path for the common inline-apply case: writeResult is already terminal, so decide the verdict
        // now and skip the per-write promise, deadline timer, and listener.
        if (writeResult.isDone())
        {
            try
            {
                computeVerdict();
                recordWarnings(writeWarnings);
                return ImmediateFuture.success(null);
            }
            catch (Throwable t)
            {
                return ImmediateFuture.failure(t);
            }
        }

        AsyncPromise<Void> outcome = new AsyncPromise<>();

        ScheduledExecutorService scheduler = requestTime.timeoutScheduler() != null
                                             ? requestTime.timeoutScheduler()
                                             : ScheduledExecutors.scheduledFastTasks;
        ScheduledFuture<?> timer = scheduler.schedule(() -> {
            if (!outcome.isDone())
            {
                try { throwTimeout(); }
                catch (WriteTimeoutException e) { outcome.tryFailure(e); }
            }
        }, Math.max(0, currentTimeoutNanos()), NANOSECONDS);

        writeResult.addListener(f -> {
            timer.cancel(false);
            if (outcome.isDone())
                return;
            try
            {
                computeVerdict();
                recordWarnings(writeWarnings);
                outcome.trySuccess(null);
            }
            catch (Throwable t)
            {
                outcome.tryFailure(t);
            }
        });
        return outcome;
    }

    // Verdict for a write that has reached a terminal state: throws the typed failure, or applies the
    // success-side warning update. Must run on the consuming thread — the warning path writes the
    // ClientWarn thread-local, so an off-thread async consumer has to restore it before calling this.
    private void checkOutcome() throws WriteTimeoutException, WriteFailureException, RetryOnDifferentSystemException
    {
        computeVerdict();

        if (replicaPlan.stillAppliesTo(ClusterMetadata.current()))
        {
            if (warningContext != null)
            {
                WriteWarningsSnapshot snapshot = warningContext.snapshot();
                if (!snapshot.isEmpty() && hintOnFailure != null)
                    CoordinatorWriteWarnings.update(hintOnFailure.get(), snapshot);
            }
        }
    }

    /** As {@link #checkOutcome}'s success side, into warnings shared by the request's thread. */
    private void recordWarnings(@Nullable Object writeWarnings)
    {
        if (writeWarnings == null || warningContext == null || hintOnFailure == null
            || !replicaPlan.stillAppliesTo(ClusterMetadata.current()))
            return;
        WriteWarningsSnapshot snapshot = warningContext.snapshot();
        if (!snapshot.isEmpty())
            CoordinatorWriteWarnings.update(writeWarnings, hintOnFailure.get(), snapshot);
    }

    // The typed verdict for a terminal write: throws WriteTimeout/WriteFailure/RetryOnDifferentSystem/
    // CoordinatorBehind on failure, returns cleanly on success. Pure — no thread-local side effects —
    // so it is safe to run on the completing thread when the result is consumed via writeResult().
    void computeVerdict() throws WriteTimeoutException, WriteFailureException, RetryOnDifferentSystemException
    {
        int candidateReplicaCount = candidateReplicaCount();
        if (blockFor() + failures > candidateReplicaCount)
        {
            // failures keeps incrementing, and this.failureReasonByEndpoint keeps getting new entries after signaling.
            // Simpler to reason about what happened by copying this.failureReasonByEndpoint and then inferring
            // failures from it
            final Map<InetAddressAndPort, RequestFailureReason> failureReasonByEndpoint = getFailureReasonByEndpointMap().keySet().stream()
                                        .filter(this::waitingFor) // DatacenterWriteResponseHandler filters errors from remote DCs
                                        .collect(toImmutableMap(Function.identity(), getFailureReasonByEndpointMap()::get));
            final int failures = failureReasonByEndpoint.size();
            if (RequestCallback.isTimeout(failureReasonByEndpoint))
                throwTimeout();

            int transactionRetryErrors = 0;
            int coordinatorBehindErrors = 0;
            for (RequestFailureReason reason : failureReasonByEndpoint.values())
            {
                if (reason == RETRY_ON_DIFFERENT_TRANSACTION_SYSTEM)
                    transactionRetryErrors++;
                if (reason == COORDINATOR_BEHIND)
                    coordinatorBehindErrors++;
            }
            int totalRetriableFailures = transactionRetryErrors + coordinatorBehindErrors;

            // Retrying might fix this
            if (candidateReplicaCount - failures + totalRetriableFailures  >= blockFor())
            {
                // Doesn't matter which we throw really but for clarity/metrics be specific
                // Retrying on the correct system might make this write succeed
                if (transactionRetryErrors > 0)
                    throw new RetryOnDifferentSystemException();
                if (coordinatorBehindErrors > 0)
                    throw new CoordinatorBehindException("Write request failed due to coordinator behind");
            }

            throw new WriteFailureException(replicaPlan.consistencyLevel(), ackCount(), blockFor(), writeType, getFailureReasonByEndpointMap());
        }
    }

    protected WriteWarningContext getWarningContext()
    {
        WriteWarningContext current;
        while (true)
        {
            current = warningContext;
            if (current != null)
                return current;

            current = new WriteWarningContext();
            if (warningsUpdater.compareAndSet(this, null, current))
                return current;
        }
    }

    private void throwTimeout()
    {
        int blockedFor = blockFor();
        int acks = ackCount();
        // It's pretty unlikely, but we can race between exiting await above and here, so
        // that we could now have enough acks. In that case, we "lie" on the acks count to
        // avoid sending confusing info to the user (see CASSANDRA-6491).
        if (acks >= blockedFor)
            acks = blockedFor - 1;
        throw new WriteTimeoutException(writeType, replicaPlan.consistencyLevel(), acks, blockedFor);
    }

    public final long currentTimeoutNanos()
    {
        long now = nanoTime();
        long requestTimeout = writeType == COUNTER
                              ? getCounterWriteRpcTimeout(NANOSECONDS)
                              : getWriteRpcTimeout(NANOSECONDS);
        return requestTime.computeTimeout(now, requestTimeout);
    }

    /**
     * Set a delegate ideal CL write response handler. Note that this could be the same as this
     * if the ideal CL and requested CL are the same.
     */
    public void setIdealCLResponseHandler(AbstractWriteResponseHandler handler)
    {
        this.idealCLDelegate = handler;
        idealCLDelegate.responsesAndExpirations = new AtomicInteger(replicaPlan.contacts().size());
    }

    /**
     * This logs the response but doesn't do any further processing related to this write response handler
     * on whether the CL was achieved. Only call this after the subclass has completed all it's processing
     * since the subclass instance may be queried to find out if the CL was achieved.
     */
    protected final void logResponseToIdealCLDelegate(Message<T> m)
    {
        //Tracking ideal CL was not configured
        if (idealCLDelegate == null)
        {
            return;
        }

        if (idealCLDelegate == this)
        {
            //Processing of the message was already done since this is the handler for the
            //ideal consistency level. Just decrement the counter.
            decrementResponseOrExpired();
        }
        else
        {
            //Let the delegate do full processing, this will loop back into the branch above
            //with idealCLDelegate == this, because the ideal write handler idealCLDelegate will always
            //be set to this in the delegate.
            idealCLDelegate.onResponse(m);
        }
    }

    protected final void logFailureOrTimeoutToIdealCLDelegate()
    {
        //Tracking ideal CL was not configured
        if (idealCLDelegate == null)
        {
            return;
        }

        //The requested CL matched ideal CL so reuse this object
        if (idealCLDelegate == this)
        {
            decrementResponseOrExpired();
        }
        else
        {
            //Have the delegate track the expired response
            idealCLDelegate.decrementResponseOrExpired();
        }
    }

    public final void expired()
    {
        logFailureOrTimeoutToIdealCLDelegate();
    }

    /**
     * @return the minimum number of endpoints that must respond.
     */
    protected int blockFor()
    {
        // During bootstrap, we have to include the pending endpoints or we may fail the consistency level
        // guarantees (see #833)
        return replicaPlan.writeQuorum();
    }

    /**
     * TODO: this method is brittle for its purpose of deciding when we should fail a query;
     *       this needs to be aware of which nodes are live/down
     * @return the total number of endpoints the request can send to.
     */
    protected int candidateReplicaCount()
    {
        if (replicaPlan.consistencyLevel().isDatacenterLocal())
            return countInOurDc(replicaPlan.liveAndDown()).allReplicas();

        return replicaPlan.liveAndDown().size();
    }

    public ConsistencyLevel consistencyLevel()
    {
        return replicaPlan.consistencyLevel();
    }

    /**
     * @return true if the message counts towards the blockFor() threshold
     */
    protected boolean waitingFor(InetAddressAndPort from)
    {
        return true;
    }

    /**
     * @return number of responses received
     */
    protected abstract int ackCount();

    public Dispatcher.RequestTime getRequestTime()
    {
        return requestTime;
    }

    /**
     * null message means "response from local write"
     */
    public abstract void onResponse(Message<T> msg);

    protected void signal()
    {
        //The ideal CL should only count as a strike if the requested CL was achieved.
        //If the requested CL is not achieved it's fine for the ideal CL to also not be achieved.
        if (idealCLDelegate != null && blockFor() + failures <= candidateReplicaCount())
        {
            idealCLDelegate.requestedCLAchieved = true;
            if (idealCLDelegate == this)
            {
                replicaPlan.keyspace().metric.idealCLWriteLatency.addNano(nanoTime() - requestTime.startedAtNanos());
            }
        }

        writeResult.trySuccess(null);
        if (callback != null)
            callback.run();
    }

    @Override
    public void onFailure(InetAddressAndPort from, RequestFailure failure)
    {
        logger.trace("Got failure {} from {}", failure, from);

        int n = waitingFor(from)
                ? failuresUpdater.incrementAndGet(this)
                : failures;

        if (failureReasonByEndpoint == null)
            synchronized (this)
            {
                if (failureReasonByEndpoint == null)
                    failureReasonByEndpoint = new ConcurrentHashMap<>();
            }
        failureReasonByEndpoint.put(from, failure.reason);

        logFailureOrTimeoutToIdealCLDelegate();

        if (blockFor() + n > candidateReplicaCount())
            signal();

        // If the failure was RETRY_ON_DIFFERENT_TRANSACTION_SYSTEM then we only want to hint once
        // and not for each instance since odds are it will be applied as a transaction at all replicas
        if (hintOnFailure != null && StorageProxy.shouldHint(replicaPlan.lookup(from)) )
        {
            if (failure.reason == RETRY_ON_DIFFERENT_TRANSACTION_SYSTEM)
            {
                if (alreadyHintedForRetryOnDifferentSystemUpdater.compareAndSet(this, 0, 1))
                    StorageProxy.submitHintForRetryOnDifferentSystem(hintOnFailure.get());
            }
            else
            {
                StorageProxy.submitHint(hintOnFailure.get(), replicaPlan.lookup(from), null);
            }
        }
    }

    @Override
    public boolean invokeOnFailure()
    {
        return true;
    }

    /**
     * Run small successful responses on {@code executor} instead of the response stage. Set it before any request
     * is sent, and only for a write that never waits on this handler from {@code executor}'s own thread: a waiter
     * there would block the responses it waits for.
     */
    public void deliverResponsesOn(Executor executor)
    {
        responseExecutor = executor;
    }

    @Override
    public Executor responseExecutor()
    {
        return responseExecutor;
    }

    /**
     * Decrement the counter for all responses/expirations and if the counter
     * hits 0 check to see if the ideal consistency level (this write response handler)
     * was reached using the signal.
     */
    private final void decrementResponseOrExpired()
    {
        int decrementedValue = responsesAndExpirations.decrementAndGet();
        if (decrementedValue == 0)
        {
            // A successful completion is a valid proxy for the CL being achieved
            // Only mark it as failed if the requested CL was achieved.
            if (!writeResult.isSuccess() && requestedCLAchieved)
            {
                replicaPlan.keyspace().metric.writeFailedIdealCL.inc();
            }
        }
    }

    /**
     * Cheap Quorum backup.  If we failed to reach quorum with our initial (full) nodes, reach out to other nodes.
     */
    public void maybeTryAdditionalReplicas(IMutation mutation, WritePerformer writePerformer, String localDC)
    {
        EndpointsForToken uncontacted = replicaPlan.liveUncontacted();
        if (uncontacted.isEmpty())
            return;

        long timeout = MAX_VALUE;
        List<ColumnFamilyStore> cfs = mutation.getTableIds().stream()
                                              .map(instance::getColumnFamilyStoreInstance)
                                              .collect(toList());
        for (ColumnFamilyStore cf : cfs)
            timeout = min(timeout, cf.additionalWriteLatencyMicros);

        // no latency information, or we're overloaded
        if (timeout > mutation.getTimeout(MICROSECONDS))
            return;

        try
        {
            if (!writeResult.await(timeout, MICROSECONDS))
            {
                for (ColumnFamilyStore cf : cfs)
                    cf.metric.additionalWrites.inc();

                writePerformer.apply(mutation, replicaPlan.withContacts(uncontacted),
                                     (AbstractWriteResponseHandler<IMutation>) this,
                                     localDC,
                                     requestTime);
            }
        }
        catch (InterruptedException e)
        {
            throw new UncheckedInterruptedException(e);
        }
    }

    private Map<InetAddressAndPort, RequestFailureReason> getFailureReasonByEndpointMap()
    {
        return failureReasonByEndpoint != null ? failureReasonByEndpoint : Collections.emptyMap();
    }
}
