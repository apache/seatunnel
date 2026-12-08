/*
 * Licensed to the Apache Software Foundation (ASF) under one or more
 * contributor license agreements.  See the NOTICE file distributed with
 * this work for additional information regarding copyright ownership.
 * The ASF licenses this file to You under the Apache License, Version 2.0
 * (the "License"); you may not use this file except in compliance with
 * the License.  You may obtain a copy of the License at
 *
 *    http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package org.apache.seatunnel.engine.cluster.lease;

import org.junit.jupiter.api.Test;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

class SelfIsolationPolicyTest {

    private static final long MILLIS = 1_000_000L;

    private final WorkerLeaseConfig config = new WorkerLeaseConfig(60_000L, 0.8d, 2, 1_000L);
    private final SelfIsolationPolicy policy = new SelfIsolationPolicy(config);

    @Test
    void isolatesBelowTheCoordinatorFenceTimeout() {
        assertEquals(48_000L, policy.isolationTimeoutMillis());
        assertTrue(policy.isolationTimeoutMillis() < config.fenceTimeoutMillis());
    }

    @Test
    void isolatesOnlyAfterTheRatioElapsed() {
        assertFalse(policy.shouldIsolate(47_999L * MILLIS, 0L));
        assertTrue(policy.shouldIsolate(48_000L * MILLIS, 0L));
    }

    @Test
    void isolatesWhenNoHeartbeatWasEverSent() {
        assertTrue(policy.shouldIsolate(0L, -1L));
    }
}
