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

import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;

import org.junit.Test;

import org.apache.cassandra.db.Keyspace;
import org.apache.cassandra.distributed.Cluster;
import org.apache.cassandra.distributed.api.ConsistencyLevel;
import org.apache.cassandra.distributed.shared.WithProperties;
import org.apache.cassandra.net.Verb;
import org.apache.cassandra.service.reads.AbstractReadExecutor;

import static org.apache.cassandra.config.CassandraRelevantProperties.SPECULATIVE_RETRY_BUDGET;
import static org.apache.cassandra.config.CassandraRelevantProperties.SPECULATIVE_RETRY_BUDGET_MIN_PER_SECOND;
import static org.assertj.core.api.Assertions.assertThat;

public class SpeculationBudgetReadTest extends TestBaseImpl
{
    @Test
    public void speculativeRetriesStayWithinBudget() throws Throwable
    {
        int reads = 40;
        try (WithProperties props = new WithProperties().set(SPECULATIVE_RETRY_BUDGET, "0.1")
                                                        .set(SPECULATIVE_RETRY_BUDGET_MIN_PER_SECOND, 2);
             Cluster cluster = builder().withNodes(3)
                                        .withConfig(c -> c.set("read_request_timeout", "2000ms"))
                                        .start())
        {
            cluster.schemaChange("CREATE KEYSPACE " + KEYSPACE + " WITH replication = {'class': 'SimpleStrategy', 'replication_factor': 3}");
            cluster.schemaChange("CREATE TABLE " + KEYSPACE + ".tbl (pk int PRIMARY KEY, v int) WITH speculative_retry = '50ms'");
            cluster.get(1).runOnInstance(() -> Keyspace.open(KEYSPACE).getColumnFamilyStore("tbl").updateSpeculationThreshold());
            // Every read from node 1 waits on a peer that never answers, so each one tries to speculate once
            cluster.filters().verbs(Verb.READ_REQ.id).from(1).to(2, 3).drop();

            ExecutorService pool = Executors.newFixedThreadPool(reads);
            List<Future<?>> futures = new ArrayList<>();
            for (int i = 0; i < reads; i++)
            {
                int pk = i;
                futures.add(pool.submit(() -> {
                    try
                    {
                        cluster.coordinator(1).execute("SELECT * FROM " + KEYSPACE + ".tbl WHERE pk = ?", ConsistencyLevel.QUORUM, pk);
                    }
                    catch (Throwable expectedTimeout)
                    {
                    }
                }));
            }
            for (Future<?> f : futures)
                f.get(30, TimeUnit.SECONDS);
            pool.shutdown();

            long granted = cluster.get(1).callOnInstance(() -> Keyspace.open(KEYSPACE).getColumnFamilyStore("tbl").metric.speculativeRetries.getCount());
            long refused = cluster.get(1).callOnInstance(() -> AbstractReadExecutor.speculationsOverBudgetCount());
            assertThat(granted + refused).describedAs("every read reached its speculation").isEqualTo(reads);
            // floor 2 + 10 % of 40 per one-second window; the reads may straddle two windows
            assertThat(granted).isBetween(2L, 12L);
            assertThat(refused).isPositive();
        }
    }
}
