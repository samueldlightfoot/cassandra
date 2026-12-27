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

import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicLong;

import org.junit.Test;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertTrue;

public class SpeculationBudgetTest
{
    private static final long SECOND = TimeUnit.SECONDS.toNanos(1);

    private final AtomicLong now = new AtomicLong(100 * SECOND);

    private static void reads(SpeculationBudget budget, int n)
    {
        for (int i = 0; i < n; i++)
            budget.onRead();
    }

    private static int acquireAll(SpeculationBudget budget)
    {
        int granted = 0;
        while (budget.tryAcquire() && granted < 1_000_000)
            granted++;
        return granted;
    }

    @Test
    public void disabledAlwaysGrants()
    {
        SpeculationBudget budget = new SpeculationBudget(0, 10, now::get);
        assertFalse(budget.enabled());
        for (int i = 0; i < 1000; i++)
            assertTrue(budget.tryAcquire());
    }

    @Test
    public void grantsFloorWithoutReads()
    {
        SpeculationBudget budget = new SpeculationBudget(0.1, 10, now::get);
        assertEquals(10, acquireAll(budget));
    }

    @Test
    public void grantsFractionOfReadsAboveFloor()
    {
        SpeculationBudget budget = new SpeculationBudget(0.1, 10, now::get);
        reads(budget, 1000);
        assertEquals(110, acquireAll(budget));
        reads(budget, 100);
        assertEquals("more reads in the window allow more retries", 10, acquireAll(budget));
    }

    @Test
    public void nextWindowStartsWithLastWindowsReads()
    {
        SpeculationBudget budget = new SpeculationBudget(0.1, 10, now::get);
        reads(budget, 1000);
        acquireAll(budget);
        now.addAndGet(SECOND);
        assertEquals("retries reset; the last window's reads carry the budget", 110, acquireAll(budget));
    }

    @Test
    public void idleWindowForgetsReads()
    {
        SpeculationBudget budget = new SpeculationBudget(0.1, 10, now::get);
        reads(budget, 1000);
        now.addAndGet(2 * SECOND);
        assertEquals(10, acquireAll(budget));
    }
}
