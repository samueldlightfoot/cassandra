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

import static org.apache.cassandra.config.CassandraRelevantProperties.SUSPENDABLE_READS_MIN_HIT_PERCENT;

/**
 * Whether a table's local reads are worth attempting inline on an event loop. An attempt that gives up is wasted
 * work, redone on the read pool; one that completes saves the hand-off to it. Below the break-even hit ratio,
 * only every {@link #SAMPLE}th read attempts, so the ratio still tracks a table that becomes cached.
 *
 * <p>Shared by every event loop without synchronization: a lost update only delays the estimate.
 */
public final class InlineReadHitRate
{
    private static final int ONE = 1 << 16;
    private static final int SHIFT = 5; // each attempt moves the ratio 1/32 of the way to its outcome
    private static final int MIN = SUSPENDABLE_READS_MIN_HIT_PERCENT.getInt() * ONE / 100;
    static final int SAMPLE = 16;

    private int ratio = ONE; // a new table attempts
    private int skipped;

    public boolean shouldAttempt()
    {
        return ratio >= MIN || ++skipped % SAMPLE == 0;
    }

    public void record(boolean completed)
    {
        int r = ratio;
        ratio = r + (((completed ? ONE : 0) - r) >> SHIFT);
    }
}
