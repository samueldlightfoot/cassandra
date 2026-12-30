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

package org.apache.cassandra.service.reads;

import java.util.concurrent.atomic.AtomicBoolean;

import org.junit.AfterClass;
import org.junit.BeforeClass;
import org.junit.Test;

import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.transport.InlineRequests;

import static org.apache.cassandra.config.CassandraRelevantProperties.CQL_ASYNC_REQUESTS;
import static org.apache.cassandra.config.CassandraRelevantProperties.CQL_INLINE_READS;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertTrue;

public class InlineReadsTest
{
    @BeforeClass
    public static void setUpClass()
    {
        CQL_ASYNC_REQUESTS.setBoolean(true);
        CQL_INLINE_READS.setBoolean(true);
        DatabaseDescriptor.daemonInitialization();
        assertTrue(InlineRequests.INLINE_READS);
    }

    @AfterClass
    public static void tearDownClass()
    {
        CQL_ASYNC_REQUESTS.reset();
        CQL_INLINE_READS.reset();
    }

    @Test
    public void aLocalReadThatThrowsDoesNotFailTheInlineRead()
    {
        AtomicBoolean handled = new AtomicBoolean();
        InlineReads.runInline(() -> handled.set(InlineReads.runOnOwner(null, () -> {
            throw new RuntimeException("corrupt sstable");
        })));
        assertTrue("the local read counts as run here; its handler has already recorded the failure", handled.get());
    }

    @Test
    public void readsOffTheInlinePathAreNotRunHere()
    {
        assertFalse(InlineReads.runOnOwner(null, () -> { throw new AssertionError("must not run"); }));
    }
}
