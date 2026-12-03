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

import org.junit.BeforeClass;
import org.junit.Test;

import org.apache.cassandra.cache.ChunkCache;
import org.apache.cassandra.config.DatabaseDescriptor;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;

public class ReadWouldBlockDisabledTest
{
    @BeforeClass
    public static void setup()
    {
        DatabaseDescriptor.daemonInitialization();
    }

    @Test
    public void scopeHasNoEffectWithTheFlagOff() throws IOException
    {
        File f = FileUtils.createTempFile("read-would-block-off", ".db");
        f.deleteOnExit();
        Files.write(f.toPath(), new byte[]{ 7, 8, 9 });
        ReadWouldBlockException.enterScope();
        try (FileHandle fh = new FileHandle.Builder(f).withChunkCache(ChunkCache.instance).complete();
             RandomAccessReader reader = fh.createReader())
        {
            assertFalse(ReadWouldBlockException.ENABLED);
            assertFalse(ReadWouldBlockException.inScope());
            reader.seek(2);
            assertEquals(9, reader.readByte());
        }
        finally
        {
            ReadWouldBlockException.exitScope();
        }
    }
}
