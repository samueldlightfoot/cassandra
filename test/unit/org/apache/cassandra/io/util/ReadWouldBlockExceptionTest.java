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

package org.apache.cassandra.io.util;

import java.io.IOException;
import java.nio.file.Files;

import org.junit.After;
import org.junit.BeforeClass;
import org.junit.Test;

import org.apache.cassandra.cache.ChunkCache;
import org.apache.cassandra.config.DatabaseDescriptor;

import static org.apache.cassandra.config.CassandraRelevantProperties.SUSPENDABLE_READS;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertNotNull;
import static org.junit.Assert.assertSame;
import static org.junit.Assert.assertTrue;
import static org.junit.Assert.fail;

public class ReadWouldBlockExceptionTest
{
    private static final int LENGTH = 1 << 16;

    static
    {
        SUSPENDABLE_READS.setBoolean(true);
    }

    @BeforeClass
    public static void setup()
    {
        DatabaseDescriptor.daemonInitialization();
        assertNotNull("test config enables the chunk cache", ChunkCache.instance);
        assertTrue(ReadWouldBlockException.ENABLED);
    }

    @After
    public void leaveScope()
    {
        ReadWouldBlockException.exitScope();
    }

    @Test
    public void cachedChunkIsServedInScope() throws IOException
    {
        try (FileHandle fh = new FileHandle.Builder(file()).withChunkCache(ChunkCache.instance).complete())
        {
            assertEquals(byteAt(100), readAt(fh, 100));
            ReadWouldBlockException.enterScope();
            assertEquals(byteAt(100), readAt(fh, 100));
        }
    }

    @Test
    public void uncachedChunkThrowsInScopeWithoutLoadingAndIsReadableOutsideIt() throws IOException
    {
        try (FileHandle fh = new FileHandle.Builder(file()).withChunkCache(ChunkCache.instance).complete();
             RandomAccessReader reader = fh.createReader())
        {
            ReadWouldBlockException.enterScope();
            assertWouldBlock(reader, 200);
            assertWouldBlock(reader, 200); // still a miss: the first attempt loaded nothing
            ReadWouldBlockException.exitScope();
            reader.seek(200);
            assertEquals(byteAt(200), reader.readByte());
        }
    }

    @Test
    public void uncachedFileThrowsInScope() throws IOException
    {
        try (FileHandle fh = new FileHandle.Builder(file()).complete();
             RandomAccessReader reader = fh.createReader())
        {
            assertEquals(byteAt(300), readAt(fh, 300));
            ReadWouldBlockException.enterScope();
            assertWouldBlock(reader, 300);
        }
    }

    @Test
    public void mmappedFileThrowsInScope() throws IOException
    {
        try (FileHandle fh = new FileHandle.Builder(file()).mmapped().complete();
             RandomAccessReader reader = fh.createReader())
        {
            assertEquals(byteAt(400), readAt(fh, 400));
            ReadWouldBlockException.enterScope();
            assertWouldBlock(reader, 400);
        }
    }

    @Test
    public void exitingTheScopeRestoresBlockingReads() throws IOException
    {
        try (FileHandle fh = new FileHandle.Builder(file()).complete())
        {
            ReadWouldBlockException.enterScope();
            ReadWouldBlockException.exitScope();
            assertEquals(byteAt(500), readAt(fh, 500));
        }
    }

    private static void assertWouldBlock(RandomAccessReader reader, long position)
    {
        try
        {
            reader.seek(position);
            reader.readByte();
            fail("read at " + position + " should not block");
        }
        catch (ReadWouldBlockException e)
        {
            assertSame(ReadWouldBlockException.INSTANCE, e);
        }
        catch (IOException e)
        {
            throw new AssertionError(e);
        }
    }

    private static byte readAt(FileHandle fh, long position) throws IOException
    {
        try (RandomAccessReader reader = fh.createReader())
        {
            reader.seek(position);
            return reader.readByte();
        }
    }

    private static byte byteAt(long position)
    {
        return (byte) (position * 31);
    }

    private static File file() throws IOException
    {
        File f = FileUtils.createTempFile("read-would-block", ".db");
        f.deleteOnExit();
        byte[] data = new byte[LENGTH];
        for (int i = 0; i < LENGTH; i++)
            data[i] = byteAt(i);
        Files.write(f.toPath(), data);
        return f;
    }
}
