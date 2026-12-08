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

import java.nio.channels.ClosedChannelException;
import java.util.concurrent.Callable;
import java.util.concurrent.TimeUnit;

import org.junit.After;
import org.junit.AfterClass;
import org.junit.Before;
import org.junit.BeforeClass;
import org.junit.Test;

import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.db.commitlog.CommitLog;
import org.apache.cassandra.distributed.test.log.ClusterMetadataTestHelper;
import org.apache.cassandra.io.IVersionedAsymmetricSerializer;
import org.apache.cassandra.io.IVersionedSerializer;
import org.apache.cassandra.io.util.DataInputPlus;
import org.apache.cassandra.io.util.DataOutputPlus;
import org.apache.cassandra.transport.NativeLoops;
import org.apache.cassandra.utils.FBUtilities;

import io.netty.channel.nio.NioEventLoopGroup;

import static org.apache.cassandra.config.CassandraRelevantProperties.CQL_INTERNODE_LOOP_CONNECTIONS;
import static org.apache.cassandra.net.OutboundConnectionsTest.REMOTE_ADDR;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertNotNull;
import static org.junit.Assert.assertNull;
import static org.junit.Assert.assertTrue;

/** Which connection a read takes when native-transport loops own internode connections. The peer never answers. */
public class OutboundLoopConnectionsTest
{
    static
    {
        // Read once, when OutboundConnections loads
        CQL_INTERNODE_LOOP_CONNECTIONS.setBoolean(true);
    }

    private static final IVersionedSerializer<Object> SMALL = new IVersionedSerializer<Object>()
    {
        public void serialize(Object o, DataOutputPlus out, int version) {}
        public Object deserialize(DataInputPlus in, int version) { return null; }
        public long serializedSize(Object o, int version) { return 64; }
    };

    private static final int LOOPS = 2;
    private static NioEventLoopGroup group;
    private static IVersionedAsymmetricSerializer<?, ?> readSerializer;

    private OutboundConnections connections;

    @BeforeClass
    public static void before() throws Exception
    {
        DatabaseDescriptor.daemonInitialization();
        ClusterMetadataTestHelper.setInstanceForTest();
        ClusterMetadataTestHelper.register(FBUtilities.getBroadcastAddressAndPort());
        ClusterMetadataTestHelper.register(REMOTE_ADDR);
        CommitLog.instance.start();
        readSerializer = Verb.READ_REQ.serializer();
        Verb.READ_REQ.unsafeSetSerializer(() -> SMALL);
        group = new NioEventLoopGroup(LOOPS);
        NativeLoops.register(group);
    }

    @AfterClass
    public static void after() throws Exception
    {
        Verb.READ_REQ.unsafeSetSerializer(() -> readSerializer);
        NativeLoops.unregister();
        group.shutdownGracefully(0, 1, TimeUnit.SECONDS).syncUninterruptibly();
    }

    @Before
    public void setup()
    {
        connections = OutboundConnections.unsafeCreate(new OutboundConnectionSettings(REMOTE_ADDR));
    }

    @After
    public void tearDown() throws Exception
    {
        connections.close(false).get(10, TimeUnit.SECONDS);
    }

    @Test
    public void aReadFromALoopNeverWaitsOnItsUnestablishedConnection() throws Exception
    {
        long fallbacks = OutboundConnections.loopFallbackCount();
        onLoop(1, () -> connections.enqueue(Message.out(Verb.READ_REQ, "read"), null));

        OutboundConnection loop = connections.loopConnection(1);
        assertNotNull("the loop's first read starts its connection", loop);
        assertNull("only the sending loop gets one", connections.loopConnection(0));
        assertEquals(0, loop.pendingCount());
        assertEquals("the read went to the shared connection", 1, connections.small.pendingCount());
        assertEquals(1, OutboundConnections.loopFallbackCount() - fallbacks);
        assertEquals("loop connections split one connection's queue",
                     DatabaseDescriptor.getInternodeApplicationSendQueueCapacityInBytes() / LOOPS,
                     (int) loop.settings().applicationSendQueueCapacityInBytes);
    }

    @Test
    public void otherThreadsAndVerbsUseTheSharedConnections() throws Exception
    {
        connections.enqueue(Message.out(Verb.READ_REQ, "read"), null);
        onLoop(0, () -> connections.enqueue(Message.out(Verb.PING_REQ, PingRequest.forSmall), null));

        assertNull(connections.loopConnection(0));
        assertNull(connections.loopConnection(1));
    }

    @Test
    public void aClosedPeerGetsNoLoopConnections() throws Exception
    {
        connections.close(false).get(10, TimeUnit.SECONDS);
        onLoop(0, () -> {
            try
            {
                connections.enqueue(Message.out(Verb.READ_REQ, "read"), null);
            }
            catch (ClosedChannelException expected)
            {
                // from the closed shared connection
            }
        });
        assertNull(connections.loopConnection(0));
    }

    @Test
    public void closingLoopConnectionsClosesThem() throws Exception
    {
        onLoop(0, () -> connections.enqueue(Message.out(Verb.READ_REQ, "read"), null));
        OutboundConnection loop = connections.loopConnection(0);
        assertNotNull(loop);

        connections.closeLoopConnections().get(10, TimeUnit.SECONDS);
        assertTrue(loop.isClosed());
        assertNull(connections.loopConnection(0));
    }

    private interface ThrowingRunnable
    {
        void run() throws Exception;
    }

    private static void onLoop(int index, ThrowingRunnable task) throws Exception
    {
        Callable<Void> call = () -> { task.run(); return null; };
        NativeLoops.loops()[index].submit(call).get(10, TimeUnit.SECONDS);
    }
}
