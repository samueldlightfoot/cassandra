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

package org.apache.cassandra.concurrent;

import java.util.BitSet;

import org.apache.cassandra.utils.NativeLibrary;

/**
 * Keeps CPU pinning on the threads that pin themselves. Linux copies a thread's CPU mask into every thread it starts,
 * so a pool worker started by a pinned event loop would run only on that loop's CPU, queued behind the loop, for the
 * rest of its life. Every {@link CassandraThread} therefore starts on the CPUs the JVM had before anything was pinned.
 */
public final class ThreadAffinity
{
    /** The JVM's CPUs before the first thread pinned itself; null while nothing is pinned. */
    private static volatile BitSet jvmCpus;

    private ThreadAffinity() {}

    /**
     * Records the calling thread's CPUs as the set new threads start on. Call on an unpinned thread before any thread
     * pins itself.
     *
     * @return false if the CPUs could not be read (non-Linux, no JNA): pinning would then leak into new threads
     */
    public static synchronized boolean recordBeforePinning()
    {
        if (jvmCpus == null)
            jvmCpus = NativeLibrary.tryGetCurrentThreadAffinity();
        return jvmCpus != null;
    }

    /** Wraps {@code task} to start on the recorded CPUs, for threads that are not {@link CassandraThread}s. */
    public static Runnable unpinned(Runnable task)
    {
        return () -> {
            unpinCurrentThread();
            task.run();
        };
    }

    /** Puts the calling thread back on the recorded CPUs, dropping a mask inherited from a pinned creator. */
    static void unpinCurrentThread()
    {
        BitSet cpus = jvmCpus;
        if (cpus != null)
            NativeLibrary.trySetCurrentThreadAffinity(cpus);
    }
}
