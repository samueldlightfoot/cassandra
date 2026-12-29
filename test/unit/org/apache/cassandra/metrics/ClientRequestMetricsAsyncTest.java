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

package org.apache.cassandra.metrics;

import java.io.IOException;

import org.junit.AfterClass;
import org.junit.BeforeClass;
import org.junit.Test;

import org.apache.cassandra.exceptions.ConfigurationException;
import org.apache.cassandra.transport.Dispatcher;

import static org.apache.cassandra.config.CassandraRelevantProperties.CQL_ASYNC_REQUESTS;
import static org.junit.Assert.assertTrue;

/** {@link ClientRequestMetricsTest} with asynchronous requests: the metrics must not depend on the mode. */
public class ClientRequestMetricsAsyncTest extends ClientRequestMetricsTest
{
    // Shadows the superclass's, so the switch is set before the server starts and reads it once
    @BeforeClass
    public static void setup() throws ConfigurationException, IOException
    {
        CQL_ASYNC_REQUESTS.setBoolean(true);
        ClientRequestMetricsTest.setup();
    }

    @AfterClass
    public static void resetAsyncRequests()
    {
        CQL_ASYNC_REQUESTS.reset();
    }

    @Test
    public void runsAsynchronously()
    {
        assertTrue(Dispatcher.ASYNC_REQUESTS);
    }
}
