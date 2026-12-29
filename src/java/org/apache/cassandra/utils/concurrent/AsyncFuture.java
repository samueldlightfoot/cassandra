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

package org.apache.cassandra.utils.concurrent;

import java.util.concurrent.Executor;
import java.util.concurrent.locks.LockSupport;
import java.util.function.BiConsumer;
import java.util.function.Function;

import javax.annotation.Nullable;

import com.google.common.util.concurrent.AsyncFunction;
import com.google.common.util.concurrent.ListenableFuture; // checkstyle: permit this import

import accord.utils.Invariants;
import accord.utils.async.AsyncResult;

import org.apache.cassandra.concurrent.ExecutionFailure;
import org.apache.cassandra.utils.concurrent.ListenerList.Waiting;

import io.netty.util.concurrent.GenericFutureListener;

import static org.apache.cassandra.utils.Clock.Global.nanoTime;
import static org.apache.cassandra.utils.concurrent.ListenerList.Notifying.NOTIFYING;

/**
 * Our default {@link Future} implementation, with all state being managed without locks (except those used by the JVM).
 *
 * Some implementation comments versus Netty's default promise:
 *  - We permit efficient initial state declaration, avoiding unnecessary CAS or lock acquisitions when mutating
 *    a Promise we are ourselves constructing (and can easily add more; only those we use have been added)
 *  - We guarantee the order of invocation of listeners (and callbacks etc, and with respect to each other)
 *  - We save some space when registering listeners, especially if there is only one listener, as we perform no
 *    extra allocations in this case.
 *  - We implement our invocation list as a concurrent stack, that is cleared on notification
 *  - We handle special values slightly differently.
 *    - We do not use a special value for null, instead using a special value to indicate the result has not been set.
 *      This means that once isSuccess() holds, the result must be a correctly typed object (modulo generics pitfalls).
 *    - All special values are also instances of FailureHolder, which simplifies a number of the logical conditions.
 */
public class AsyncFuture<V> extends AbstractFuture<V>
{
    public AsyncFuture()
    {
        super();
    }

    protected AsyncFuture(V immediateSuccess)
    {
        super(immediateSuccess);
    }

    protected AsyncFuture(Throwable immediateFailure)
    {
        super(immediateFailure);
    }

    protected AsyncFuture(FailureHolder initialState)
    {
        super(initialState);
    }

    protected AsyncFuture(GenericFutureListener<? extends io.netty.util.concurrent.Future<? super V>> listener)
    {
        super(listener);
    }

    protected AsyncFuture(FailureHolder initialState, GenericFutureListener<? extends io.netty.util.concurrent.Future<? super V>> listener)
    {
        super(initialState, listener);
    }

    /**
     * Shared implementation of various promise completion methods.
     * Updates the result if it is possible to do so, returning success/failure.
     *
     * If the promise is UNSET the new value will succeed;
     *          if it is UNCANCELLABLE it will succeed only if the new value is not CANCELLED
     *          otherwise it will fail, as isDone() is implied
     *
     * If the update succeeds, and the new state implies isDone(), any listeners and waiters will be notified
     */
    boolean trySet(Object v)
    {
        while (true)
        {
            Object current = result;
            if (isDone(current) || (current == UNCANCELLABLE && (v == CANCELLED || v == UNCANCELLABLE)))
                return false;
            if (resultUpdater.compareAndSet(this, current, v))
            {
                if (v != UNCANCELLABLE)
                    ListenerList.notify(listenersUpdater, this);
                return true;
            }
        }
    }

    /**
     * Logically append {@code newListener} to {@link #listeners}
     * (at this stage it is a stack, so we actually prepend)
     *
     * @param newListener must be either a {@link ListenerList} or {@link GenericFutureListener}
     */
    void appendListener(ListenerList<V> newListener)
    {
        ListenerList.push(listenersUpdater, this, newListener);
        if (isDone())
            ListenerList.notify(listenersUpdater, this);
    }

    /**
     * Logically append {@code newListener} to {@link #listeners}
     * (at this stage it is a stack, so we actually prepend)
     *
     * @param newListener must be either a {@link ListenerList} or {@link GenericFutureListener}
     */
    boolean appendListenerIfNotNotifying(ListenerList<V> newListener)
    {
        return ListenerList.pushIfNotNotifying(listenersUpdater, this, newListener);
    }

    /**
     * Attach-on-done fast path: a synchronously-applied write completes this future before the caller
     * attaches, so the common case would allocate a {@code CallbackBiConsumerListener} only to drain it
     * immediately. When the future is already terminal and would notify inline (no notify executor), and
     * we can claim the empty listener slot ({@code null -> NOTIFYING}), run the callback directly and skip
     * the allocation. Claiming NOTIFYING is what keeps this safe: a callback that re-enters and adds a
     * listener sees NOTIFYING, defers, and is drained in order by {@link ListenerList#drainAfterInline}
     * (firing nested was the bug in the earlier naive inline form). The callback body mirrors
     * {@code CallbackBiConsumerListener.run}; exceptions are routed exactly as its executor path.
     */
    @Override
    public AbstractFuture<V> addCallback(BiConsumer<? super V, Throwable> callback)
    {
        if (INLINE_WHEN_DONE
            && isDone() && notifyExecutor() == null && listenersUpdater.compareAndSet(this, null, NOTIFYING))
        {
            try
            {
                if (isSuccess()) callback.accept(getNow(), null);
                else callback.accept(null, cause());
            }
            catch (Throwable t)
            {
                ExecutionFailure.handle(t);
            }
            finally
            {
                ListenerList.drainAfterInline(listenersUpdater, this);
            }
            return this;
        }
        return super.addCallback(callback);
    }

    /**
     * Support {@link com.google.common.util.concurrent.Futures#transform} natively
     *
     * See {@link #addListener(GenericFutureListener)} for ordering semantics.
     */
    @Override
    public <T> Future<T> map(Function<? super V, ? extends T> mapper, Executor executor)
    {
        return map(new AsyncFuture<>(), mapper, executor);
    }

    /**
     * Support {@link com.google.common.util.concurrent.Futures#transformAsync(ListenableFuture, AsyncFunction, Executor)} natively
     *
     * See {@link #addListener(GenericFutureListener)} for ordering semantics.
     */
    @Override
    public <T> Future<T> flatMap(Function<? super V, ? extends AsyncResult<T>> flatMapper, @Nullable Executor executor)
    {
        return flatMap(new AsyncFuture<>(), flatMapper, executor);
    }

    /**
     * Attach-on-done fast path (mirrors {@link #addCallback}): when this future is already terminal and would
     * notify inline, apply the mapper straight into {@code result}, skipping the listener node and lambda that
     * {@code super.map} allocates via {@code addListener}. {@code result} is still allocated -- it is the return
     * value; only the notification wrapper is saved. Claiming the slot {@code null -> NOTIFYING} keeps a
     * re-entrant add ordered via {@link ListenerList#drainAfterInline}. Failure is recorded in {@code result}
     * and routed to {@link ExecutionFailure} exactly as the listener body's {@code result.tryFailure(t); throw t}
     * is (the throw lands in the listener executor's handler).
     */
    @Override
    protected <T> Future<T> map(AbstractFuture<T> result, Function<? super V, ? extends T> mapper, @Nullable Executor executor)
    {
        if (INLINE_WHEN_DONE
            && isDone() && executor == null && notifyExecutor() == null && listenersUpdater.compareAndSet(this, null, NOTIFYING))
        {
            try
            {
                if (isSuccess()) result.trySet(mapper.apply(getNow()));
                else result.tryFailure(cause());
            }
            catch (Throwable t)
            {
                result.tryFailure(t);
                ExecutionFailure.handle(t);
            }
            finally
            {
                ListenerList.drainAfterInline(listenersUpdater, this);
            }
            return result;
        }
        return super.map(result, mapper, executor);
    }

    /**
     * Support {@link com.google.common.util.concurrent.Futures#transformAsync(ListenableFuture, AsyncFunction, Executor)} natively
     *
     * See {@link #addListener(GenericFutureListener)} for ordering semantics.
     */
    @Override
    public <T> Future<T> andThenAsync(Function<? super V, ? extends Future<T>> andThen, @Nullable Executor executor)
    {
        return andThenAsync(new AsyncFuture<>(), andThen, executor);
    }

    /**
     * Wait for this future to complete {@link Awaitable#await()}
     */
    @Override
    public AsyncFuture<V> await() throws InterruptedException
    {
        if (isDone())
            return this;

        Waiting<V> waiting = new Waiting<>();
        if (!appendListenerIfNotNotifying(waiting))
        {
            Invariants.require(isDone());
            return this;
        }

        while (true)
        {
            if (isDone())
                return this;

            LockSupport.park();

            if (Thread.interrupted())
            {
                waiting.cancel();
                throw new InterruptedException();
            }
        }
    }

    @Override
    public boolean awaitUntil(long nanoTimeDeadline) throws InterruptedException
    {
        if (isDone())
            return true;

        Waiting<V> waiting = new Waiting<>();
        if (!appendListenerIfNotNotifying(waiting))
        {
            Invariants.require(isDone());
            return true;
        }

        while (true)
        {
            if (isDone())
                return true;

            long wait = nanoTimeDeadline - nanoTime();
            if (wait <= 0)
            {
                waiting.cancel();
                return false;
            }

            LockSupport.parkNanos(wait);

            if (Thread.interrupted())
            {
                waiting.cancel();
                throw new InterruptedException();
            }
        }
    }
}

