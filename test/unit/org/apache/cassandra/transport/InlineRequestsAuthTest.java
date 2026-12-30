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
package org.apache.cassandra.transport;

import com.datastax.driver.core.PreparedStatement;
import com.datastax.driver.core.Session;

import org.junit.AfterClass;
import org.junit.BeforeClass;
import org.junit.Test;

import org.apache.cassandra.auth.AllowAllCIDRAuthorizer;
import org.apache.cassandra.auth.AuthenticatedUser;
import org.apache.cassandra.auth.Roles;
import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.cql3.CQLTester;

import io.netty.channel.nio.NioEventLoopGroup;

import static org.apache.cassandra.config.CassandraRelevantProperties.CQL_ASYNC_REQUESTS;
import static org.apache.cassandra.config.CassandraRelevantProperties.CQL_INLINE_READS;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertTrue;

public class InlineRequestsAuthTest extends CQLTester
{
    private static NioEventLoopGroup loops;

    @BeforeClass
    public static void setUpClass()
    {
        // Read once at class-init, which server preparation triggers
        CQL_ASYNC_REQUESTS.setBoolean(true);
        CQL_INLINE_READS.setBoolean(true);
        CQLTester.setUpClass();
        requireAuthentication();
        DatabaseDescriptor.setCIDRAuthorizer(new AllowAllCIDRAuthorizer());
        for (var cache : new org.apache.cassandra.auth.AuthCache<?, ?>[]{ AuthenticatedUser.permissionsCache, AuthenticatedUser.networkPermissionsCache, Roles.cache })
            cache.setValidity(60_000);
        loops = new NioEventLoopGroup(2);
        NativeLoops.register(loops);
        requireNetwork(server -> server.withEventLoopGroup(loops), cluster -> {});
        assertTrue(InlineRequests.INLINE_READS);
    }

    @AfterClass
    public static void tearDownClass()
    {
        NativeLoops.unregister();
        CQL_ASYNC_REQUESTS.reset();
        CQL_INLINE_READS.reset();
    }

    @Test
    public void readsRunInlineOnlyWithTheirAuthorizationCached() throws Throwable
    {
        createTable("CREATE TABLE %s (k int PRIMARY KEY, v int)");
        execute("INSERT INTO %s (k, v) VALUES (1, 10)");
        useSuperUser();
        executeNet("CREATE ROLE reader WITH LOGIN = true AND PASSWORD = 'reader'");
        executeNet(formatQuery("GRANT SELECT ON TABLE %s TO reader"));
        useUser("reader", "reader");
        Session session = sessionNet();
        PreparedStatement select = session.prepare(formatQuery("SELECT v FROM %s WHERE k = ?"));

        AuthenticatedUser.permissionsCache.invalidate();
        long before = InlineRequests.inlineReadCount();
        assertEquals(10, session.execute(select.bind(1)).one().getInt(0));
        assertEquals("a permissions miss reads the auth tables, so the read must not run inline", before, InlineRequests.inlineReadCount());

        assertEquals(10, session.execute(select.bind(1)).one().getInt(0));
        assertEquals("with its permissions cached the read runs inline", before + 1, InlineRequests.inlineReadCount());
    }
}
