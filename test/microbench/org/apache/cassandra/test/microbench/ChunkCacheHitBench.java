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

package org.apache.cassandra.test.microbench;

import java.io.IOException;
import java.nio.file.Files;
import java.util.concurrent.TimeUnit;

import org.openjdk.jmh.annotations.Benchmark;
import org.openjdk.jmh.annotations.BenchmarkMode;
import org.openjdk.jmh.annotations.Fork;
import org.openjdk.jmh.annotations.Level;
import org.openjdk.jmh.annotations.Measurement;
import org.openjdk.jmh.annotations.Mode;
import org.openjdk.jmh.annotations.OutputTimeUnit;
import org.openjdk.jmh.annotations.Param;
import org.openjdk.jmh.annotations.Scope;
import org.openjdk.jmh.annotations.Setup;
import org.openjdk.jmh.annotations.State;
import org.openjdk.jmh.annotations.TearDown;
import org.openjdk.jmh.annotations.Threads;
import org.openjdk.jmh.annotations.Warmup;

import org.apache.cassandra.cache.ChunkCache;
import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.io.util.File;
import org.apache.cassandra.io.util.FileHandle;
import org.apache.cassandra.io.util.FileUtils;
import org.apache.cassandra.io.util.RandomAccessReader;
import org.apache.cassandra.io.util.ReadWouldBlockException;

import static org.apache.cassandra.config.CassandraRelevantProperties.SUSPENDABLE_READS;

/**
 * Cost of a chunk-cache hit, which every rebuffer of a cached file pays: with suspendable reads off, on outside
 * the non-blocking scope (a read-pool thread), and on inside it (an inline read on an event loop).
 */
@BenchmarkMode(Mode.AverageTime)
@OutputTimeUnit(TimeUnit.NANOSECONDS)
@Warmup(iterations = 5, time = 1, timeUnit = TimeUnit.SECONDS)
@Measurement(iterations = 10, time = 1, timeUnit = TimeUnit.SECONDS)
// Event loops are FastThreadLocalThreads, whose thread-locals take the fast path
@Fork(value = 3, jvmArgsAppend = { "-Xmx1G", "-Djmh.executor=CUSTOM", "-Djmh.executor.class=org.apache.cassandra.test.microbench.FastThreadExecutor" })
@Threads(1)
@State(Scope.Thread)
public class ChunkCacheHitBench
{
    private static final int CHUNKS = 64;
    private static final int CHUNK = 4096; // a seek to the next chunk always rebuffers

    @Param({ "off", "on_outside_scope", "on_inside_scope" })
    public String mode;

    private FileHandle fh;
    private RandomAccessReader reader;
    private int next;

    @Setup(Level.Trial)
    public void setup() throws IOException
    {
        // Read once when the class loads, so before anything touches it; each param value runs in its own fork
        SUSPENDABLE_READS.setBoolean(!mode.equals("off"));
        DatabaseDescriptor.daemonInitialization();
        File f = FileUtils.createTempFile("chunk-cache-hit", ".db");
        f.deleteOnExit();
        Files.write(f.toPath(), new byte[CHUNKS * CHUNK]);
        fh = new FileHandle.Builder(f).bufferSize(CHUNK).withChunkCache(ChunkCache.instance).complete();
        reader = fh.createReader();
        for (int i = 0; i < CHUNKS; i++)
            read(i);
        if (mode.equals("on_inside_scope"))
            ReadWouldBlockException.enterScope();
    }

    @TearDown(Level.Trial)
    public void teardown()
    {
        ReadWouldBlockException.exitScope();
        reader.close();
        fh.close();
    }

    @Benchmark
    public byte rebufferOnHit() throws IOException
    {
        next = (next + 1) % CHUNKS;
        return read(next);
    }

    private byte read(int chunk) throws IOException
    {
        reader.seek((long) chunk * CHUNK);
        return reader.readByte();
    }
}
