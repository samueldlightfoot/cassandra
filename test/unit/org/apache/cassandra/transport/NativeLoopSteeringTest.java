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

import java.util.concurrent.TimeUnit;

import org.junit.Test;

import org.apache.cassandra.net.LoopSteeringGroup;

import io.netty.channel.nio.NioEventLoopGroup;

import static org.apache.cassandra.config.CassandraRelevantProperties.CQL_NATIVE_LOOP_STEERING;
import static org.junit.Assert.assertSame;
import static org.junit.Assert.assertTrue;

/** With steering on, the CQL listener places client connections on the registered native loops by source port. */
public class NativeLoopSteeringTest
{
    static
    {
        // Read once, when PipelineConfigurator loads
        CQL_NATIVE_LOOP_STEERING.setBoolean(true);
    }

    @Test
    public void onlyTheRegisteredLoopsAreSteered()
    {
        NioEventLoopGroup loops = new NioEventLoopGroup(3), other = new NioEventLoopGroup(2);
        try
        {
            assertSame("no loops registered", loops, PipelineConfigurator.childGroup(loops));

            NativeLoops.register(loops);
            assertTrue(PipelineConfigurator.childGroup(loops) instanceof LoopSteeringGroup);
            assertSame("a group that is not the registered loops keeps Netty's placement", other, PipelineConfigurator.childGroup(other));
        }
        finally
        {
            NativeLoops.unregister();
            loops.shutdownGracefully(0, 1, TimeUnit.SECONDS);
            other.shutdownGracefully(0, 1, TimeUnit.SECONDS);
        }
    }
}
