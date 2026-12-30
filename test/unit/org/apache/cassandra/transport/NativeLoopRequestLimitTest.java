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

import java.lang.reflect.Field;

import org.junit.BeforeClass;
import org.junit.Test;

import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.net.AbstractMessageHandler;
import org.apache.cassandra.net.FrameDecoder;

import io.netty.channel.embedded.EmbeddedChannel;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertTrue;
import static org.mockito.Mockito.CALLS_REAL_METHODS;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;

public class NativeLoopRequestLimitTest
{
    @BeforeClass
    public static void setUp()
    {
        DatabaseDescriptor.daemonInitialization();
    }

    @Test
    public void fillsAtCapAndResumesEveryPausedConnectionAtHalf()
    {
        NativeLoopRequestLimit limit = new NativeLoopRequestLimit(4);
        CQLMessageHandler<?> first = mock(CQLMessageHandler.class);
        CQLMessageHandler<?> second = mock(CQLMessageHandler.class);

        for (int i = 0; i < 3; i++)
            limit.acquire();
        assertFalse("below the cap", limit.full());
        limit.acquire();
        assertTrue("at the cap", limit.full());

        limit.pause(first);
        limit.pause(second);
        limit.release();
        verify(first, never()).scheduleResume();
        assertEquals("above half the cap nothing resumes", 2, limit.pausedConnections());

        limit.release();
        verify(first, times(1)).scheduleResume();
        verify(second, times(1)).scheduleResume();
        assertEquals(0, limit.pausedConnections());

        limit.release();
        limit.release();
        verify(first, times(1)).scheduleResume();
        assertEquals(0, limit.inFlight());
    }

    @Test
    public void capOfOneResumesOnlyWhenEmpty()
    {
        NativeLoopRequestLimit limit = new NativeLoopRequestLimit(1);
        CQLMessageHandler<?> handler = mock(CQLMessageHandler.class);
        limit.acquire();
        limit.acquire();
        limit.pause(handler);
        limit.release();
        verify(handler, never()).scheduleResume();
        limit.release();
        verify(handler, times(1)).scheduleResume();
    }

    @Test
    public void aConnectionClosedWhilePausedIsNotReactivated() throws Exception
    {
        CQLMessageHandler<?> handler = mock(CQLMessageHandler.class, CALLS_REAL_METHODS);
        EmbeddedChannel channel = new EmbeddedChannel();
        FrameDecoder decoder = mock(FrameDecoder.class);
        set(handler, "channel", channel);
        set(handler, "decoder", decoder);
        set(handler, "isClosed", true);

        handler.scheduleResume();
        channel.runPendingTasks();
        verify(decoder, never()).reactivate();

        set(handler, "isClosed", false);
        handler.scheduleResume();
        channel.runPendingTasks();
        verify(decoder, times(1)).reactivate();
    }

    private static void set(Object target, String name, Object value) throws ReflectiveOperationException
    {
        Field field = AbstractMessageHandler.class.getDeclaredField(name);
        field.setAccessible(true);
        field.set(target, value);
    }
}
