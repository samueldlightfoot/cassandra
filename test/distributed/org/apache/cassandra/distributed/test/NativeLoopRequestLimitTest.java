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
import java.util.concurrent.TimeUnit;

import com.datastax.driver.core.PoolingOptions;
import com.datastax.driver.core.PreparedStatement;
import com.datastax.driver.core.ProtocolVersion;
import com.datastax.driver.core.ResultSetFuture;
import com.datastax.driver.core.Session;
import com.datastax.driver.core.SocketOptions;

import org.junit.AfterClass;
import org.junit.BeforeClass;
import org.junit.Test;

import org.apache.cassandra.distributed.Cluster;
import org.apache.cassandra.transport.NativeLoopRequestLimit;

import static org.apache.cassandra.config.CassandraRelevantProperties.CQL_ASYNC_REQUESTS;
import static org.apache.cassandra.config.CassandraRelevantProperties.CQL_INLINE_READS;
import static org.apache.cassandra.config.CassandraRelevantProperties.CQL_NATIVE_LOOP_MAX_REQUESTS_IN_FLIGHT;
import static org.apache.cassandra.distributed.api.Feature.GOSSIP;
import static org.apache.cassandra.distributed.api.Feature.NATIVE_PROTOCOL;
import static org.apache.cassandra.distributed.api.Feature.NETWORK;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertTrue;

public class NativeLoopRequestLimitTest extends TestBaseImpl
{
    private static final int ROWS = 100;
    private static final int CONCURRENT = 500;

    @BeforeClass
    public static void setUpClass()
    {
        // Read once at class-init inside the instance, so they must be set before the instance starts.
        CQL_ASYNC_REQUESTS.setString("true");
        CQL_INLINE_READS.setString("true");
        CQL_NATIVE_LOOP_MAX_REQUESTS_IN_FLIGHT.setString("2");
    }

    @AfterClass
    public static void tearDownClass()
    {
        CQL_ASYNC_REQUESTS.reset();
        CQL_INLINE_READS.reset();
        CQL_NATIVE_LOOP_MAX_REQUESTS_IN_FLIGHT.reset();
    }

    @Test
    public void pausedConnectionsFinishEveryRequestAndLeaveNothingInFlight() throws Throwable
    {
        try (Cluster cluster = init(Cluster.build(1).withConfig(c -> c.with(NATIVE_PROTOCOL, GOSSIP, NETWORK)).start()))
        {
            try (com.datastax.driver.core.Cluster driver = driver(cluster); Session session = driver.connect())
            {
                session.execute("CREATE KEYSPACE rf1 WITH replication = {'class':'SimpleStrategy','replication_factor':1}");
                session.execute("CREATE TABLE rf1.tbl (k int PRIMARY KEY, v int)");
                PreparedStatement insert = session.prepare("INSERT INTO rf1.tbl (k, v) VALUES (?, ?)");
                for (int i = 0; i < ROWS; i++)
                    session.execute(insert.bind(i, i * 100));

                long pausesBefore = pauses(cluster);
                PreparedStatement select = session.prepare("SELECT v FROM rf1.tbl WHERE k = ?");
                List<ResultSetFuture> reads = new ArrayList<>();
                for (int i = 0; i < CONCURRENT; i++)
                    reads.add(session.executeAsync(select.bind(i % ROWS)));
                for (int i = 0; i < CONCURRENT; i++)
                    assertEquals((i % ROWS) * 100, reads.get(i).getUninterruptibly(30, TimeUnit.SECONDS).one().getInt(0));

                assertTrue("500 concurrent requests against a cap of 2 must pause the connection", pauses(cluster) > pausesBefore);
                awaitNothingInFlight(cluster);
            }

            // A client that leaves mid-flight must not leave its requests counted against the loop
            com.datastax.driver.core.Cluster leaving = driver(cluster);
            Session leavingSession = leaving.connect();
            PreparedStatement select = leavingSession.prepare("SELECT v FROM rf1.tbl WHERE k = ?");
            for (int i = 0; i < CONCURRENT; i++)
                leavingSession.executeAsync(select.bind(i % ROWS));
            leaving.close();
            awaitNothingInFlight(cluster);

            try (com.datastax.driver.core.Cluster driver = driver(cluster); Session session = driver.connect())
            {
                PreparedStatement again = session.prepare("SELECT v FROM rf1.tbl WHERE k = ?");
                for (int i = 0; i < ROWS; i++)
                    assertEquals(i * 100, session.execute(again.bind(i)).one().getInt(0));
            }
            awaitNothingInFlight(cluster);
        }
    }

    private static com.datastax.driver.core.Cluster driver(Cluster cluster)
    {
        return com.datastax.driver.core.Cluster.builder()
                                               .addContactPoint(cluster.get(1).broadcastAddress().getHostString())
                                               .withProtocolVersion(ProtocolVersion.V5)
                                               .withSocketOptions(new SocketOptions().setReadTimeoutMillis(30000))
                                               .withPoolingOptions(new PoolingOptions().setMaxRequestsPerConnection(com.datastax.driver.core.HostDistance.LOCAL, 2048))
                                               .build();
    }

    private static long pauses(Cluster cluster)
    {
        return cluster.get(1).callOnInstance(() -> NativeLoopRequestLimit.pauseCount());
    }

    private static void awaitNothingInFlight(Cluster cluster) throws InterruptedException
    {
        long inFlight = -1;
        for (int i = 0; i < 100; i++)
        {
            inFlight = cluster.get(1).callOnInstance(() -> NativeLoopRequestLimit.inFlightOnAllLoops());
            if (inFlight == 0)
                return;
            Thread.sleep(100);
        }
        assertEquals("requests still counted in flight", 0, inFlight);
    }
}
