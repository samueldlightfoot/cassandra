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

import org.junit.BeforeClass;
import org.junit.Test;

/** Schema changes while replica writes keep arriving on the loops: later writes go where the new schema requires. */
public class ReplicaWriteLoopSchemaChangeTest extends ReplicaWriteLoopTestBase
{
    @BeforeClass
    public static void setUpClass() throws Throwable
    {
        startCluster("tbl", "idx", "sai", "mv");
    }

    @Test
    public void aLegacyIndexAddedMidLoadSendsLaterWritesToTheStage() throws Throwable
    {
        schemaChangeMidLoad("idx", "CREATE INDEX idx_n ON ks.idx (n)", false);
        assertFound("SELECT k FROM ks.idx WHERE n = ?", nextKey.get() - 1);
    }

    @Test
    public void aViewAddedMidLoadSendsLaterWritesToTheStage() throws Throwable
    {
        schemaChangeMidLoad("mv", "CREATE MATERIALIZED VIEW ks.mv_by_n AS SELECT k, n FROM ks.mv WHERE n IS NOT NULL AND k IS NOT NULL PRIMARY KEY (n, k)", false);
        assertFound("SELECT k FROM ks.mv_by_n WHERE n = ?", nextKey.get() - 1);
    }

    @Test
    public void anSaiIndexAddedMidLoadKeepsWritesOnTheLoops() throws Throwable
    {
        schemaChangeMidLoad("sai", "CREATE INDEX sai_n ON ks.sai (n) USING 'sai'", true);
        assertFound("SELECT k FROM ks.sai WHERE n = ?", nextKey.get() - 1);
    }
}
