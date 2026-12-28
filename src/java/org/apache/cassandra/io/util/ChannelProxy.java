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
import java.nio.MappedByteBuffer;
import java.nio.channels.FileChannel;
import java.nio.channels.WritableByteChannel;
import java.nio.file.OpenOption;
import java.nio.file.StandardOpenOption;

import com.sun.nio.file.ExtendedOpenOption;

import org.apache.cassandra.io.FSReadError;
import org.apache.cassandra.utils.NativeLibrary;
import org.apache.cassandra.utils.concurrent.RefCounted;
import org.apache.cassandra.utils.concurrent.SharedCloseableImpl;
import org.apache.cassandra.utils.memory.MemoryUtil;

import static org.apache.cassandra.config.CassandraRelevantProperties.NOWAIT_READS_KNOWN_LENGTH;

/**
 * A proxy of a FileChannel that:
 *
 * - implements reference counting
 * - exports only thread safe FileChannel operations
 * - wraps IO exceptions into runtime exceptions
 *
 * Tested by RandomAccessReaderTest.
 */
public final class ChannelProxy extends SharedCloseableImpl
{
    public static final boolean KNOWN_LENGTH = NOWAIT_READS_KNOWN_LENGTH.getBoolean();


    public enum IOMode
    {
        BUFFERED,
        DIRECT
    }

    private final File file;
    private final String filePath;
    private final FileChannel channel;
    private static final int FD_UNKNOWN = -2;
    // The channel's fd, read on first use in a non-blocking scope; a racing first read only repeats the lookup
    private int fd = FD_UNKNOWN;

    public static FileChannel openChannel(File file, OpenOption... openOptions)
    {
        try
        {
            return FileChannel.open(file.toPath(), openOptions);
        }
        catch (IOException e)
        {
            throw new RuntimeException(e);
        }
    }

    private static OpenOption[] openOptions(IOMode ioMode)
    {
        switch (ioMode)
        {
            case DIRECT:
                return new OpenOption[]{ StandardOpenOption.READ, ExtendedOpenOption.DIRECT };
            case BUFFERED:
                return new OpenOption[]{ StandardOpenOption.READ };
            default:
                throw new IllegalArgumentException("Unknown IOMode " + ioMode);
        }
    }

    public ChannelProxy(String path)
    {
        this(new File(path));
    }

    public ChannelProxy(File file)
    {
        this(file, IOMode.BUFFERED);
    }

    public ChannelProxy(File file, IOMode ioMode)
    {
        this(file, openChannel(file, openOptions(ioMode)));
    }

    public ChannelProxy(File file, FileChannel channel)
    {
        super(new Cleanup(file.path(), channel));

        this.file = file;
        this.filePath = file.path();
        this.channel = channel;
    }

    public ChannelProxy(ChannelProxy copy)
    {
        super(copy);

        this.file = copy.file;
        this.filePath = copy.filePath;
        this.channel = copy.channel;
    }

    private final static class Cleanup implements RefCounted.Tidy
    {
        final String filePath;
        final FileChannel channel;

        Cleanup(String filePath, FileChannel channel)
        {
            this.filePath = filePath;
            this.channel = channel;
        }

        public String name()
        {
            return filePath;
        }

        public void tidy()
        {
            try
            {
                channel.close();
            }
            catch (IOException e)
            {
                throw new FSReadError(e, filePath);
            }
        }
    }

    /**
     * {@link #sharedCopy()} can not be used if thread will be interruped, as the backing channel will be closed.
     *
     * @return a new channel instance
     */
    public final ChannelProxy newChannel()
    {
        return new ChannelProxy(filePath);
    }

    public ChannelProxy sharedCopy()
    {
        return new ChannelProxy(this);
    }

    public String filePath()
    {
        return filePath;
    }

    public File file()
    {
        return file;
    }

    public int read(ByteBuffer buffer, long position)
    {
        return read(buffer, position, -1);
    }

    /**
     * @param knownLength the file length the caller already holds, or -1. In a non-blocking scope it replaces
     *                    {@link #size()}, whose lock every reader of this file shares.
     */
    public int read(ByteBuffer buffer, long position, long knownLength)
    {
        if (ReadWouldBlockException.inScope())
            return readIfCached(buffer, position, KNOWN_LENGTH && knownLength >= 0 ? knownLength : -1);
        try
        {
            // FIXME: consider wrapping in a while loop
            return channel.read(buffer, position);
        }
        catch (IOException e)
        {
            throw new FSReadError(e, filePath);
        }
    }

    /**
     * In a non-blocking scope: the read, if the page cache holds every byte of it; otherwise gives up. A short read
     * that stops before the end of the file means the rest is not cached, so it gives up too.
     */
    private int readIfCached(ByteBuffer buffer, long position, long knownLength)
    {
        if (!ReadWouldBlockException.NOWAIT || !MemoryUtil.isExactlyDirect(buffer))
        {
            ReadWouldBlockException.checkStorageRead();   // throws: a read path that should have given up earlier
            throw new AssertionError();
        }
        int f = fd;
        if (f == FD_UNKNOWN)
            fd = f = NativeLibrary.getfd(channel);
        int n = f < 0 ? NativeLibrary.READ_WOULD_BLOCK : NativeLibrary.tryPreadNowait(f, buffer, position);
        if (n < 0)
            throw ReadWouldBlockException.pageCacheMiss();
        if (n < buffer.remaining())
        {
            long length = knownLength >= 0 ? knownLength : size();
            if (n == 0 && position >= length)
                return -1;   // as FileChannel.read at the end of the file
            if (position + n < length)
                throw ReadWouldBlockException.pageCacheMiss();
        }
        buffer.position(buffer.position() + n);
        ReadWouldBlockException.countPageCacheRead();
        return n;
    }

    public long transferTo(long position, long count, WritableByteChannel target)
    {
        try
        {
            return channel.transferTo(position, count, target);
        }
        catch (IOException e)
        {
            throw new FSReadError(e, filePath);
        }
    }

    public MappedByteBuffer map(FileChannel.MapMode mode, long position, long size)
    {
        try
        {
            return channel.map(mode, position, size);
        }
        catch (IOException e)
        {
            throw new FSReadError(e, filePath);
        }
    }

    public long size()
    {
        try
        {
            return channel.size();
        }
        catch (IOException e)
        {
            throw new FSReadError(e, filePath);
        }
    }

    public int getFileDescriptor()
    {
        return NativeLibrary.getfd(channel);
    }

    @Override
    public String toString()
    {
        return filePath();
    }
}
