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
package org.apache.cassandra.db.filter;

import java.util.Arrays;

import org.junit.Test;

import org.apache.cassandra.db.BufferClusteringBound;
import org.apache.cassandra.db.Clustering;
import org.apache.cassandra.db.ClusteringBound;
import org.apache.cassandra.db.ClusteringComparator;
import org.apache.cassandra.db.Slice;
import org.apache.cassandra.db.marshal.Int32Type;
import org.apache.cassandra.utils.btree.BTreeSet;

import static org.apache.cassandra.utils.ByteBufferUtil.bytes;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertTrue;

public class ClusteringIndexNamesFilterTest
{
    private static final ClusteringComparator INT = new ClusteringComparator(Int32Type.instance);

    private static Clustering<?> c(int v)
    {
        return Clustering.make(bytes(v));
    }

    private static ClusteringIndexNamesFilter names(ClusteringComparator comparator, Clustering<?>... clusterings)
    {
        BTreeSet.Builder<Clustering<?>> builder = BTreeSet.builder(comparator);
        builder.addAll(Arrays.asList(clusterings));
        return new ClusteringIndexNamesFilter(builder.build(), false);
    }

    @Test
    public void testIntersectsSingleClusteringMatchesMultiClustering()
    {
        ClusteringIndexNamesFilter single = names(INT, c(5));
        // 100 lies outside every slice below, so both filters must agree
        ClusteringIndexNamesFilter multi = names(INT, c(5), c(100));

        Slice[] included = { Slice.ALL,
                             Slice.make(c(5)),
                             Slice.make(c(1), c(10)),
                             Slice.make(BufferClusteringBound.inclusiveStartOf(bytes(5)), BufferClusteringBound.exclusiveEndOf(bytes(6))) };
        Slice[] excluded = { Slice.make(c(6), c(10)),
                             Slice.make(c(1), c(4)),
                             Slice.make(BufferClusteringBound.exclusiveStartOf(bytes(5)), BufferClusteringBound.inclusiveEndOf(bytes(10))),
                             Slice.make(BufferClusteringBound.inclusiveStartOf(bytes(1)), BufferClusteringBound.exclusiveEndOf(bytes(5))) };

        for (Slice slice : included)
        {
            assertTrue(slice.toString(INT), single.intersects(INT, slice));
            assertEquals(slice.toString(INT), multi.intersects(INT, slice), single.intersects(INT, slice));
        }
        for (Slice slice : excluded)
        {
            assertFalse(slice.toString(INT), single.intersects(INT, slice));
            assertEquals(slice.toString(INT), multi.intersects(INT, slice), single.intersects(INT, slice));
        }
    }

    @Test
    public void testIntersectsWithoutClusteringColumns()
    {
        ClusteringComparator none = new ClusteringComparator();
        Slice covered = Slice.make(ClusteringBound.inclusiveStartOf(Clustering.EMPTY), ClusteringBound.inclusiveEndOf(Clustering.EMPTY));

        assertTrue(names(none, Clustering.EMPTY).intersects(none, covered));
        assertTrue(names(none, Clustering.EMPTY).intersects(none, Slice.ALL));
        assertFalse(names(none).intersects(none, Slice.ALL));
    }
}
