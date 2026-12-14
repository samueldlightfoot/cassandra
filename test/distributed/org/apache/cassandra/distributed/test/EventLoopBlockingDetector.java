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

package org.apache.cassandra.distributed.test;

import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;

import jdk.jfr.Recording;
import jdk.jfr.consumer.RecordedEvent;
import jdk.jfr.consumer.RecordedThread;
import jdk.jfr.consumer.RecordingFile;

/**
 * Finds blocking on native-transport event loop threads with JFR, which sees parks, monitor waits, sleeps and file or
 * socket reads wherever they happen, not only in Cassandra's own waits. Every in-JVM instance shares the JVM, so the
 * recording covers all nodes.
 */
final class EventLoopBlockingDetector
{
    /** Netty's default name for the NIO native-transport worker loops; internode loops are named Messaging-EventLoop. */
    static final String CLIENT_LOOP_PREFIX = "nioEventLoopGroup-";
    /** The epoll transport's name for the same loops, used on Linux. */
    private static final String EPOLL_CLIENT_LOOP_PREFIX = "epollEventLoopGroup-";

    private static final String[] EVENTS = { "jdk.ThreadPark", "jdk.JavaMonitorEnter", "jdk.JavaMonitorWait",
                                             "jdk.ThreadSleep", "jdk.FileRead", "jdk.SocketRead" };

    interface Body
    {
        void run() throws Throwable;
    }

    private EventLoopBlockingDetector() {}

    /**
     * Runs {@code body} under JFR and returns blocking events on client event loop threads, except the loop's own
     * non-blocking reads of its sockets, class loading's jar reads, the selector's wake-up lock, and test-only reference
     * tracing. Warm the path up first, so other first-use work stays out of the recording.
     */
    static List<RecordedEvent> onClientLoops(Body body) throws Throwable
    {
        // Matching no thread would report no blocking without checking anything
        if (Thread.getAllStackTraces().keySet().stream().noneMatch(t -> isClientLoop(t.getName())))
            throw new AssertionError("no native-transport event loop threads are running: nothing to check");

        Path file = Files.createTempFile("event-loop-blocking", ".jfr");
        try (Recording recording = new Recording())
        {
            for (String event : EVENTS)
                recording.enable(event).withThreshold(Duration.ZERO).withStackTrace();
            recording.start();
            body.run();
            recording.stop();
            recording.dump(file);

            List<RecordedEvent> blocked = new ArrayList<>();
            for (RecordedEvent event : RecordingFile.readAllEvents(file))
            {
                RecordedThread thread = event.getThread();
                if (thread == null || !isClientLoop(thread.getJavaName()))
                    continue;
                if (event.getEventType().getName().equals("jdk.SocketRead") && isNettyNioRead(event))
                    continue;
                if (event.getEventType().getName().equals("jdk.FileRead") && event.getString("path").endsWith(".jar"))
                    continue;
                if (event.getEventType().getName().equals("jdk.JavaMonitorEnter") && isSelectorWakeup(event))
                    continue;
                if (isRecorderItself(event) || isRefTrace(event))
                    continue;
                blocked.add(event);
            }
            return blocked;
        }
        finally
        {
            Files.deleteIfExists(file);
        }
    }

    private static boolean isClientLoop(String threadName)
    {
        return threadName != null && (threadName.startsWith(CLIENT_LOOP_PREFIX) || threadName.startsWith(EPOLL_CLIENT_LOOP_PREFIX));
    }

    /** The JDK selector's own wake-up lock: another thread waking the loop as it clears the last wake-up. */
    private static boolean isSelectorWakeup(RecordedEvent event)
    {
        return event.getStackTrace() != null
               && event.getStackTrace().getFrames().stream()
                       .anyMatch(f -> f.getMethod().getType().getName().startsWith("sun.nio.ch.")
                                      && f.getMethod().getName().equals("clearInterrupt"));
    }

    /** JFR's own event writer, recording another event: an artefact of the recording. */
    private static boolean isRecorderItself(RecordedEvent event)
    {
        return event.getStackTrace() != null
               && !event.getStackTrace().getFrames().isEmpty()
               && event.getStackTrace().getFrames().get(0).getMethod().getType().getName().startsWith("jdk.jfr.internal.");
    }

    /** A reference's creation stack, captured only when tests trace references ({@code cassandra.debugrefcount}). */
    private static boolean isRefTrace(RecordedEvent event)
    {
        return event.getStackTrace() != null
               && event.getStackTrace().getFrames().stream()
                       .anyMatch(f -> f.getMethod().getType().getName().equals("org.apache.cassandra.utils.concurrent.Ref$Debug"));
    }

    private static boolean isNettyNioRead(RecordedEvent event)
    {
        return event.getStackTrace() != null
               && event.getStackTrace().getFrames().stream()
                       .anyMatch(f -> f.getMethod().getType().getName().startsWith("io.netty.channel.nio.AbstractNioByteChannel"));
    }
}
