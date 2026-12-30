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
package org.apache.cassandra.distributed.test;

import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.Callable;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;

import com.datastax.driver.core.PreparedStatement;
import com.datastax.driver.core.Session;

import net.bytebuddy.ByteBuddy;
import net.bytebuddy.dynamic.loading.ClassLoadingStrategy;
import net.bytebuddy.implementation.MethodDelegation;
import net.bytebuddy.implementation.bind.annotation.RuntimeType;
import net.bytebuddy.implementation.bind.annotation.SuperCall;

import org.junit.Test;

import org.apache.cassandra.distributed.Cluster;
import org.apache.cassandra.exceptions.RetryOnDifferentSystemException;
import org.apache.cassandra.service.StorageProxy;
import org.apache.cassandra.transport.NativeLoops;
import org.apache.cassandra.utils.concurrent.AsyncPromise;

import static net.bytebuddy.matcher.ElementMatchers.named;
import static org.apache.cassandra.config.CassandraRelevantProperties.CQL_ASYNC_REQUESTS;
import static org.apache.cassandra.distributed.api.Feature.GOSSIP;
import static org.apache.cassandra.distributed.api.Feature.NATIVE_PROTOCOL;
import static org.apache.cassandra.distributed.api.Feature.NETWORK;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertTrue;

public class AsyncWriteRetryTest extends TestBaseImpl
{
    @Test
    public void aRetryCompletedOnAnEventLoopRunsOnTheRequestPool() throws Throwable
    {
        CQL_ASYNC_REQUESTS.setString("true");
        try (Cluster cluster = init(Cluster.build(1)
                                           .withInstanceInitializer(FailFirstAttempt::install)
                                           .withConfig(c -> c.with(NATIVE_PROTOCOL, GOSSIP, NETWORK))
                                           .start());
             com.datastax.driver.core.Cluster driver = com.datastax.driver.core.Cluster.builder()
                                                                                         .addContactPoint(cluster.get(1).broadcastAddress().getHostString())
                                                                                         .build();
             Session session = driver.connect())
        {
            session.execute("CREATE TABLE " + KEYSPACE + ".tbl (k int PRIMARY KEY, v int)");
            PreparedStatement insert = session.prepare("INSERT INTO " + KEYSPACE + ".tbl (k, v) VALUES (?, ?)");

            cluster.get(1).runOnInstance(() -> FailFirstAttempt.arm());
            session.execute(insert.bind(1, 10));

            List<Integer> loops = cluster.get(1).callOnInstance(() -> new ArrayList<>(FailFirstAttempt.attemptLoops));
            assertEquals("a failed attempt and its retry", 2, loops.size());
            assertTrue("the first attempt runs on the request pool", loops.get(0) < 0);
            assertEquals("the retry leaves the loop that completed the failed attempt", -1, (int) loops.get(1));
            assertEquals(10, session.execute("SELECT v FROM " + KEYSPACE + ".tbl WHERE k = 1").one().getInt(0));
        }
        finally
        {
            CQL_ASYNC_REQUESTS.reset();
        }
    }

    /** Fails the first attempt with a retry, completed on a native-transport loop as a routed response would be. */
    public static class FailFirstAttempt
    {
        static final AtomicBoolean recording = new AtomicBoolean();
        static final List<Integer> attemptLoops = new CopyOnWriteArrayList<>();

        static void install(ClassLoader cl, int node)
        {
            new ByteBuddy().rebase(StorageProxy.class)
                           .method(named("mutateAsync"))
                           .intercept(MethodDelegation.to(FailFirstAttempt.class))
                           .make()
                           .load(cl, ClassLoadingStrategy.Default.INJECTION);
        }

        static void arm()
        {
            attemptLoops.clear();
            recording.set(true);
        }

        @RuntimeType
        public static Object mutateAsync(@SuperCall Callable<?> zuper) throws Exception
        {
            if (!recording.get())
                return zuper.call();
            attemptLoops.add(NativeLoops.currentIndex());
            if (attemptLoops.size() > 1)
            {
                recording.set(false);
                return zuper.call();
            }
            AsyncPromise<Void> failed = new AsyncPromise<>();
            // Late enough that the attempt is already listening, so its retry runs on the loop
            NativeLoops.loops()[0].schedule(() -> failed.tryFailure(new RetryOnDifferentSystemException()), 200, TimeUnit.MILLISECONDS);
            return failed;
        }
    }
}
