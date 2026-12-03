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

import io.netty.util.concurrent.FastThreadLocal;

import static org.apache.cassandra.config.CassandraRelevantProperties.SUSPENDABLE_READS;

/**
 * Thrown inside a non-blocking read scope when a read would have to wait for storage. The read is abandoned and
 * redone where blocking is allowed.
 *
 * Deliberately not an IOException, CorruptSSTableException, IllegalArgumentException or IndexOutOfBoundsException:
 * sstable readers mark the sstable suspect on those.
 */
public final class ReadWouldBlockException extends RuntimeException
{
    public static final boolean ENABLED = SUSPENDABLE_READS.getBoolean();

    // Preallocated and stackless: thrown on every chunk-cache miss in scope, so it must cost no allocation.
    public static final ReadWouldBlockException INSTANCE = new ReadWouldBlockException();

    private static final FastThreadLocal<Boolean> IN_SCOPE = new FastThreadLocal<>();

    private ReadWouldBlockException()
    {
        super("read would block on storage", null, false, false);
    }

    /** Until {@link #exitScope()}, reads on this thread throw {@link #INSTANCE} instead of loading from storage. */
    public static void enterScope()
    {
        IN_SCOPE.set(Boolean.TRUE);
    }

    public static void exitScope()
    {
        IN_SCOPE.set(Boolean.FALSE);
    }

    public static boolean inScope()
    {
        return ENABLED && IN_SCOPE.get() == Boolean.TRUE;
    }

    /** Throws if this thread must not block on storage. */
    public static void checkMayBlock()
    {
        if (inScope())
            throw INSTANCE;
    }
}
