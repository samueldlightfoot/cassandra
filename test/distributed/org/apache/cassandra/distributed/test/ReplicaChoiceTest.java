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

import java.util.HashSet;
import java.util.List;
import java.util.Set;

import org.junit.Test;

import org.apache.cassandra.db.ColumnFamilyStore;
import org.apache.cassandra.db.DecoratedKey;
import org.apache.cassandra.db.Keyspace;
import org.apache.cassandra.distributed.Cluster;
import org.apache.cassandra.locator.InetAddressAndPort;
import org.apache.cassandra.locator.NetworkTopologyProximity;
import org.apache.cassandra.locator.ReplicaPlan;
import org.apache.cassandra.locator.ReplicaPlans;
import org.apache.cassandra.service.StorageService;
import org.apache.cassandra.service.reads.ReadCoordinator;
import org.apache.cassandra.utils.FBUtilities;

import static org.apache.cassandra.utils.ByteBufferUtil.bytes;
import static org.assertj.core.api.Assertions.assertThat;

public class ReplicaChoiceTest extends TestBaseImpl
{
    private static final int SAMPLES = 2000;

    @Test
    public void quorumReadsSpreadOverEquallyNearPeers() throws Throwable
    {
        try (Cluster cluster = builder().withNodes(3)
                                        .withConfig(c -> c.set("node_proximity", "ShuffledNetworkTopologyProximity")
                                                          .set("dynamic_snitch", false))
                                        .start())
        {
            cluster.schemaChange("CREATE KEYSPACE " + KEYSPACE + " WITH replication = {'class': 'SimpleStrategy', 'replication_factor': 3}");
            cluster.schemaChange("CREATE TABLE " + KEYSPACE + ".tbl (pk int PRIMARY KEY, v int)");

            // [self first, peer A second, peer B second, distinct orders under the deterministic proximity]
            long[] counts = cluster.get(1).callOnInstance(() -> {
                Keyspace keyspace = Keyspace.open(KEYSPACE);
                ColumnFamilyStore cfs = keyspace.getColumnFamilyStore("tbl");
                DecoratedKey key = cfs.decorateKey(bytes(1));
                InetAddressAndPort self = FBUtilities.getBroadcastAddressAndPort();
                NetworkTopologyProximity ringOrder = new NetworkTopologyProximity();
                InetAddressAndPort firstPeer = null;
                long selfFirst = 0, firstPeerSecond = 0, otherSecond = 0;
                Set<List<InetAddressAndPort>> ringOrders = new HashSet<>();
                for (int i = 0; i < SAMPLES; i++)
                {
                    ReplicaPlan.ForTokenRead plan = ReplicaPlans.forRead(keyspace, cfs.getTableId(), key.getToken(), null,
                                                                         org.apache.cassandra.db.ConsistencyLevel.QUORUM,
                                                                         cfs.metadata().params.speculativeRetry,
                                                                         ReadCoordinator.DEFAULT);
                    List<InetAddressAndPort> contacts = plan.contacts().endpointList();
                    if (contacts.get(0).equals(self))
                        selfFirst++;
                    if (firstPeer == null)
                        firstPeer = contacts.get(1);
                    if (contacts.get(1).equals(firstPeer))
                        firstPeerSecond++;
                    else
                        otherSecond++;
                    ringOrders.add(ringOrder.sortedByProximity(self, StorageService.instance.getNaturalReplicasForToken(KEYSPACE, bytes(1))).endpointList());
                }
                return new long[]{ selfFirst, firstPeerSecond, otherSecond, ringOrders.size() };
            });
            assertThat(counts[0]).describedAs("the local replica is always contacted first").isEqualTo(SAMPLES);
            assertThat(counts[1]).describedAs("each peer serves about half the remote reads").isBetween(SAMPLES * 4L / 10, SAMPLES * 6L / 10);
            assertThat(counts[2]).isBetween(SAMPLES * 4L / 10, SAMPLES * 6L / 10);
            assertThat(counts[3]).describedAs("ring order alone always picks the same peer").isEqualTo(1);
        }
    }
}
