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
package org.apache.cassandra.cql3;

import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;

import com.github.benmanes.caffeine.cache.RemovalCause;

import org.junit.Test;

import org.apache.cassandra.concurrent.ScheduledExecutors;
import org.apache.cassandra.service.ClientState;
import org.apache.cassandra.transport.NativeLoops;
import org.apache.cassandra.transport.messages.ResultMessage;
import org.apache.cassandra.utils.MD5Digest;

import io.netty.channel.nio.NioEventLoopGroup;

import static org.junit.Assert.assertEquals;

public class PreparedStatementEvictionTest extends CQLTester
{
    @Test
    public void anEvictionOnAnEventLoopDeletesItsRowElsewhere() throws Throwable
    {
        createTable("CREATE TABLE %s (k int PRIMARY KEY, v int)");
        MD5Digest id = prepare("SELECT v FROM %s WHERE k = ?").statementId;
        assertEquals(1, persisted(id));

        NioEventLoopGroup loops = new NioEventLoopGroup(1);
        CountDownLatch release = new CountDownLatch(1);
        try
        {
            NativeLoops.register(loops);
            ScheduledExecutors.optionalTasks.execute(() -> awaitUninterruptibly(release));
            loops.next().submit(() -> QueryProcessor.evictPreparedStatement(id, RemovalCause.SIZE)).get();
            assertEquals("the loop does not delete the row itself", 1, persisted(id));
        }
        finally
        {
            release.countDown();
            NativeLoops.unregister();
            loops.shutdownGracefully(0, 1, TimeUnit.SECONDS).syncUninterruptibly();
        }
        ScheduledExecutors.optionalTasks.submit(() -> {}).get();
        assertEquals(0, persisted(id));
    }

    @Test
    public void aDeleteQueuedByAnEvictionKeepsALaterPrepare() throws Throwable
    {
        createTable("CREATE TABLE %s (k int PRIMARY KEY, v int)");
        String query = formatQuery("SELECT v FROM %s WHERE k = ?");
        MD5Digest id = prepare("SELECT v FROM %s WHERE k = ?").statementId;

        NioEventLoopGroup loops = new NioEventLoopGroup(1);
        CountDownLatch release = new CountDownLatch(1);
        try
        {
            NativeLoops.register(loops);
            ScheduledExecutors.optionalTasks.execute(() -> awaitUninterruptibly(release));
            loops.next().submit(() -> QueryProcessor.evictPreparedStatement(id, RemovalCause.SIZE)).get();
            QueryProcessor.clearPreparedStatementsCache();
            ResultMessage.Prepared again = QueryProcessor.instance.prepare(query, ClientState.forInternalCalls());
            assertEquals(id, again.statementId);
        }
        finally
        {
            release.countDown();
            NativeLoops.unregister();
            loops.shutdownGracefully(0, 1, TimeUnit.SECONDS).syncUninterruptibly();
        }
        ScheduledExecutors.optionalTasks.submit(() -> {}).get();
        assertEquals("the re-prepare's row is newer than the eviction", 1, persisted(id));
    }

    private static int persisted(MD5Digest id)
    {
        return QueryProcessor.executeInternal("SELECT prepared_id FROM system.prepared_statements WHERE prepared_id = ?", id.byteBuffer()).size();
    }

    private static void awaitUninterruptibly(CountDownLatch latch)
    {
        try
        {
            latch.await(30, TimeUnit.SECONDS);
        }
        catch (InterruptedException e)
        {
            Thread.currentThread().interrupt();
        }
    }
}
