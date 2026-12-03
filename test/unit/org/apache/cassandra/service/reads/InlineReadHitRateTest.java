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

import org.junit.Test;

import static org.junit.Assert.assertEquals;

public class InlineReadHitRateTest
{
    private static final int READS = 16 * InlineReadHitRate.SAMPLE;

    @Test
    public void newTableAttemptsEveryRead()
    {
        assertEquals(READS, attempts(new InlineReadHitRate()));
    }

    @Test
    public void mostlyCompletingTableKeepsAttempting()
    {
        InlineReadHitRate hits = new InlineReadHitRate();
        for (int i = 0; i < 1000; i++)
            hits.record(i % 2 == 0);
        assertEquals("half the attempts complete, above the 25% default", READS, attempts(hits));
    }

    @Test
    public void tableThatGivesUpOnlySamplesAndRecovers()
    {
        InlineReadHitRate hits = new InlineReadHitRate();
        for (int i = 0; i < 10_000; i++)
            hits.record(false);
        assertEquals(READS / InlineReadHitRate.SAMPLE, attempts(hits));

        for (int i = 0; i < 100; i++)
            hits.record(true);
        assertEquals("the table is cached again", READS, attempts(hits));
    }

    private static int attempts(InlineReadHitRate hits)
    {
        int n = 0;
        for (int i = 0; i < READS; i++)
            if (hits.shouldAttempt())
                n++;
        return n;
    }
}
