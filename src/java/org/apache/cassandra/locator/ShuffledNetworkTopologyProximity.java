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

package org.apache.cassandra.locator;

import java.util.concurrent.ThreadLocalRandom;

/**
 * {@link NetworkTopologyProximity}'s order (this node, then its datacenter, then its rack), with equally near replicas
 * in a random order on each call. The stable sort otherwise keeps ring order among equals, so where every node owns
 * every range one node comes first for most of them and serves most remote reads.
 *
 * <p>Meant to run with {@code dynamic_snitch: false}: the dynamic snitch re-sorts by latency score and sends every
 * coordinator to the same lowest-scored peer.
 */
public class ShuffledNetworkTopologyProximity extends NetworkTopologyProximity
{
    @Override
    public <C extends ReplicaCollection<? extends C>> C sortedByProximity(InetAddressAndPort address, C unsorted)
    {
        if (unsorted.size() < 2)
            return unsorted;
        // One seed per call keeps the comparator consistent within the sort
        int seed = ThreadLocalRandom.current().nextInt();
        return unsorted.sorted((r1, r2) -> {
            int c = compareEndpoints(address, r1, r2);
            return c != 0 ? c : Integer.compare(tieBreak(seed, r1), tieBreak(seed, r2));
        });
    }

    private static int tieBreak(int seed, Replica replica)
    {
        // murmur3's finalizer: a seeded order that is uniform over the replicas
        int h = seed ^ replica.endpoint().hashCode();
        h ^= h >>> 16;
        h *= 0x85ebca6b;
        h ^= h >>> 13;
        h *= 0xc2b2ae35;
        h ^= h >>> 16;
        return h;
    }
}
