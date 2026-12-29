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

import java.lang.reflect.Method;
import java.net.InetSocketAddress;
import java.util.Collections;
import java.util.concurrent.Callable;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicLong;

import com.datastax.driver.core.BatchStatement;
import com.datastax.driver.core.ConsistencyLevel;
import com.datastax.driver.core.PreparedStatement;
import com.datastax.driver.core.Session;
import com.datastax.driver.core.SimpleStatement;
import com.datastax.driver.core.Statement;
import com.datastax.driver.core.policies.RoundRobinPolicy;
import com.datastax.driver.core.policies.WhiteListPolicy;

import net.bytebuddy.ByteBuddy;
import net.bytebuddy.dynamic.loading.ClassLoadingStrategy;
import net.bytebuddy.implementation.MethodDelegation;
import net.bytebuddy.implementation.bind.annotation.Origin;
import net.bytebuddy.implementation.bind.annotation.RuntimeType;
import net.bytebuddy.implementation.bind.annotation.SuperCall;

import org.junit.Test;

import org.apache.cassandra.distributed.Cluster;
import org.apache.cassandra.service.AbstractWriteResponseHandler;
import org.apache.cassandra.service.StorageProxy;
import org.apache.cassandra.transport.Dispatcher;
import org.apache.cassandra.transport.Message;
import org.apache.cassandra.utils.concurrent.AbstractFuture;

import static net.bytebuddy.matcher.ElementMatchers.named;
import static net.bytebuddy.matcher.ElementMatchers.takesArguments;
import static org.apache.cassandra.config.CassandraRelevantProperties.ASYNC_COORDINATOR_READS;
import static org.apache.cassandra.config.CassandraRelevantProperties.CQL_ASYNC_REQUESTS;
import static org.apache.cassandra.distributed.api.Feature.GOSSIP;
import static org.apache.cassandra.distributed.api.Feature.NATIVE_PROTOCOL;
import static org.apache.cassandra.distributed.api.Feature.NETWORK;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertTrue;

public class AsyncRequestsSwitchTest extends TestBaseImpl
{
    private static final String[] ASYNC_ENTRY_POINTS = { "executeAsync", "mutateWithTriggersAsync", "readAsync", "outcome" };

    @Test
    public void synchronousByDefault() throws Throwable
    {
        try (Cluster cluster = cluster())
        {
            assertFalse(cluster.get(1).callOnInstance(() -> Dispatcher.ASYNC_REQUESTS));
            assertFalse(cluster.get(1).callOnInstance(() -> AbstractFuture.INLINE_WHEN_DONE));
            runWorkload(cluster);
            for (String method : ASYNC_ENTRY_POINTS)
                assertEquals(method, 0L, calls(cluster, method));
            assertTrue(calls(cluster, "execute") > 0);
            assertTrue(calls(cluster, "mutateWithTriggers") > 0);
        }
    }

    @Test
    public void asynchronousWhenSet() throws Throwable
    {
        CQL_ASYNC_REQUESTS.setBoolean(true);
        ASYNC_COORDINATOR_READS.setBoolean(true);
        try (Cluster cluster = cluster())
        {
            assertTrue(cluster.get(1).callOnInstance(() -> Dispatcher.ASYNC_REQUESTS));
            assertTrue(cluster.get(1).callOnInstance(() -> AbstractFuture.INLINE_WHEN_DONE));
            runWorkload(cluster);
            for (String method : ASYNC_ENTRY_POINTS)
                assertTrue(method, calls(cluster, method) > 0);
        }
        finally
        {
            CQL_ASYNC_REQUESTS.reset();
            ASYNC_COORDINATOR_READS.reset();
        }
    }

    private static Cluster cluster() throws Throwable
    {
        return init(Cluster.build(3)
                           .withInstanceInitializer(Calls::install)
                           .withConfig(c -> c.with(NATIVE_PROTOCOL, GOSSIP, NETWORK))
                           .start());
    }

    private static void runWorkload(Cluster cluster)
    {
        try (com.datastax.driver.core.Cluster driver = com.datastax.driver.core.Cluster.builder()
                                                                                       .addContactPoint(cluster.get(1).broadcastAddress().getHostString())
                                                                                       .withLoadBalancingPolicy(new WhiteListPolicy(new RoundRobinPolicy(),
                                                                                                                                    Collections.singletonList(new InetSocketAddress(cluster.get(1).broadcastAddress().getAddress(), 9042))))
                                                                                       .build();
             Session session = driver.connect())
        {
            session.execute("CREATE TABLE " + KEYSPACE + ".tbl (k int, c int, v int, PRIMARY KEY (k, c))");
            cluster.get(1).runOnInstance(() -> Calls.reset());

            PreparedStatement insert = session.prepare("INSERT INTO " + KEYSPACE + ".tbl (k, c, v) VALUES (?, ?, ?)");
            for (int c = 0; c < 10; c++)
                session.execute(insert.bind(1, c, c).setConsistencyLevel(ConsistencyLevel.QUORUM));
            session.execute(new SimpleStatement("INSERT INTO " + KEYSPACE + ".tbl (k, c, v) VALUES (2, 0, 0)").setConsistencyLevel(ConsistencyLevel.QUORUM));

            BatchStatement logged = new BatchStatement(BatchStatement.Type.LOGGED);
            logged.add(insert.bind(3, 0, 0));
            logged.add(insert.bind(4, 0, 0));
            session.execute(logged.setConsistencyLevel(ConsistencyLevel.QUORUM));
            BatchStatement unlogged = new BatchStatement(BatchStatement.Type.UNLOGGED);
            unlogged.add(insert.bind(5, 0, 0));
            session.execute(unlogged.setConsistencyLevel(ConsistencyLevel.QUORUM));

            session.execute(new SimpleStatement("INSERT INTO " + KEYSPACE + ".tbl (k, c, v) VALUES (6, 0, 0) IF NOT EXISTS"));

            PreparedStatement select = session.prepare("SELECT v FROM " + KEYSPACE + ".tbl WHERE k = ?");
            assertEquals(10, session.execute(select.bind(1).setConsistencyLevel(ConsistencyLevel.QUORUM).setFetchSize(3)).all().size());
            assertEquals(1, session.execute(select.bind(6).setConsistencyLevel(ConsistencyLevel.QUORUM)).all().size());

            Statement tracedWrite = insert.bind(7, 0, 0).setConsistencyLevel(ConsistencyLevel.QUORUM).enableTracing();
            session.execute(tracedWrite);
            Statement tracedRead = select.bind(7).setConsistencyLevel(ConsistencyLevel.QUORUM).enableTracing();
            assertEquals(1, session.execute(tracedRead).all().size());
        }
    }

    private static long calls(Cluster cluster, String method)
    {
        return cluster.get(1).callOnInstance(() -> Calls.count(method));
    }

    public static class Calls
    {
        static final ConcurrentHashMap<String, AtomicLong> counts = new ConcurrentHashMap<>();

        static void install(ClassLoader cl, int node)
        {
            new ByteBuddy().rebase(Message.Request.class)
                           .method(named("execute").and(takesArguments(2)).or(named("executeAsync").and(takesArguments(2))))
                           .intercept(MethodDelegation.to(Calls.class))
                           .make()
                           .load(cl, ClassLoadingStrategy.Default.INJECTION);
            new ByteBuddy().rebase(StorageProxy.class)
                           .method(named("mutateWithTriggers").or(named("mutateWithTriggersAsync")).or(named("readAsync")))
                           .intercept(MethodDelegation.to(Calls.class))
                           .make()
                           .load(cl, ClassLoadingStrategy.Default.INJECTION);
            new ByteBuddy().rebase(AbstractWriteResponseHandler.class)
                           .method(named("outcome"))
                           .intercept(MethodDelegation.to(Calls.class))
                           .make()
                           .load(cl, ClassLoadingStrategy.Default.INJECTION);
        }

        static void reset()
        {
            counts.clear();
        }

        static long count(String method)
        {
            AtomicLong count = counts.get(method);
            return count == null ? 0 : count.get();
        }

        @RuntimeType
        public static Object intercept(@Origin Method method, @SuperCall Callable<?> zuper) throws Exception
        {
            counts.computeIfAbsent(method.getName(), name -> new AtomicLong()).incrementAndGet();
            return zuper.call();
        }
    }
}
