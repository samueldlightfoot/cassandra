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
import java.nio.ByteBuffer;
import java.nio.channels.FileChannel;
import java.nio.file.Files;
import java.nio.file.StandardOpenOption;

import org.junit.After;
import org.junit.BeforeClass;
import org.junit.Test;

import org.apache.cassandra.cache.ChunkCache;
import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.utils.NativeLibrary;

import static org.apache.cassandra.config.CassandraRelevantProperties.SUSPENDABLE_READS;
import static org.apache.cassandra.config.CassandraRelevantProperties.SUSPENDABLE_READS_NOWAIT;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertNotNull;
import static org.junit.Assert.assertSame;
import static org.junit.Assert.assertTrue;
import static org.junit.Assert.fail;
import static org.junit.Assume.assumeTrue;

public class ReadNowaitTest
{
    // Ends 1,000 bytes into a chunk, so the last read is short at the end of the file
    private static final int LENGTH = (1 << 16) + 1000;

    static
    {
        SUSPENDABLE_READS.setBoolean(true);
        SUSPENDABLE_READS_NOWAIT.setBoolean(true);
    }

    @BeforeClass
    public static void setup()
    {
        DatabaseDescriptor.daemonInitialization();
        assertNotNull("test config enables the chunk cache", ChunkCache.instance);
        assertTrue(ReadWouldBlockException.NOWAIT);
    }

    @After
    public void leaveScope()
    {
        ReadWouldBlockException.exitScope();
    }

    @Test
    public void chunkInPageCacheButNotChunkCacheIsReadInScope() throws IOException
    {
        File f = file();
        assumeTrue("needs preadv2 RWF_NOWAIT (Linux)", cached(f));
        try (FileHandle fh = new FileHandle.Builder(f).withChunkCache(ChunkCache.instance).complete())
        {
            long reads = ReadWouldBlockException.pageCacheReads();
            ReadWouldBlockException.enterScope();
            assertEquals(byteAt(200), readAt(fh, 200));
            assertEquals(byteAt(LENGTH - 1), readAt(fh, LENGTH - 1));
            assertTrue("read from the page cache", ReadWouldBlockException.pageCacheReads() >= reads + 2);
        }
    }

    @Test
    public void chunkInNeitherCacheGivesUpInScopeAndIsReadableOutsideIt() throws IOException
    {
        File f = file();
        assumeTrue("needs preadv2 RWF_NOWAIT (Linux)", cached(f));
        assumeTrue("needs page cache eviction (posix_fadvise)", evict(f));
        try (FileHandle fh = new FileHandle.Builder(f).withChunkCache(ChunkCache.instance).complete();
             RandomAccessReader reader = fh.createReader())
        {
            long misses = ReadWouldBlockException.pageCacheMisses();
            ReadWouldBlockException.enterScope();
            assertWouldBlock(reader, 300);
            assertEquals(misses + 1, ReadWouldBlockException.pageCacheMisses());
            ReadWouldBlockException.exitScope();
            reader.seek(300);
            assertEquals(byteAt(300), reader.readByte());
        }
    }

    @Test
    public void uncachedFileReadsFromPageCacheInScopeAndRecoversAfterGivingUp() throws IOException
    {
        File f = file();
        assumeTrue("needs preadv2 RWF_NOWAIT (Linux)", cached(f));
        try (FileHandle fh = new FileHandle.Builder(f).complete();
             RandomAccessReader reader = fh.createReader())
        {
            ReadWouldBlockException.enterScope();
            reader.seek(400);
            assertEquals(byteAt(400), reader.readByte());
            ReadWouldBlockException.exitScope();

            assumeTrue("needs page cache eviction (posix_fadvise)", evict(f));
            ReadWouldBlockException.enterScope();
            assertWouldBlock(reader, LENGTH - 10);
            ReadWouldBlockException.exitScope();
            // The abandoned rebuffer must not leave stale bytes behind for the same reader
            reader.seek(LENGTH - 10);
            assertEquals(byteAt(LENGTH - 10), reader.readByte());
        }
    }

    @Test
    public void mmappedFileStillGivesUpInScope() throws IOException
    {
        File f = file();
        try (FileHandle fh = new FileHandle.Builder(f).mmapped().complete();
             RandomAccessReader reader = fh.createReader())
        {
            assertEquals(byteAt(500), readAt(fh, 500));
            ReadWouldBlockException.enterScope();
            assertWouldBlock(reader, 500);
        }
    }

    /** True if the whole file reads with RWF_NOWAIT: the kernel and filesystem support it and the file is cached. */
    private static boolean cached(File f) throws IOException
    {
        try (FileChannel ch = FileChannel.open(f.toPath(), StandardOpenOption.READ))
        {
            ByteBuffer buf = ByteBuffer.allocateDirect(LENGTH);
            return NativeLibrary.tryPreadNowait(NativeLibrary.getfd(ch), buf, 0) == LENGTH;
        }
    }

    /** Drops the file from the page cache; false if the filesystem keeps it (tmpfs, some overlays). */
    private static boolean evict(File f) throws IOException
    {
        try (FileChannel ch = FileChannel.open(f.toPath(), StandardOpenOption.READ))
        {
            int fd = NativeLibrary.getfd(ch);
            NativeLibrary.trySync(fd);
            NativeLibrary.trySkipCache(fd, 0, 0L, f.path());
            return NativeLibrary.tryPreadNowait(fd, ByteBuffer.allocateDirect(LENGTH), 0) == NativeLibrary.READ_WOULD_BLOCK;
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
        File f = FileUtils.createTempFile("read-nowait", ".db");
        f.deleteOnExit();
        byte[] data = new byte[LENGTH];
        for (int i = 0; i < LENGTH; i++)
            data[i] = byteAt(i);
        Files.write(f.toPath(), data);
        return f;
    }
}
