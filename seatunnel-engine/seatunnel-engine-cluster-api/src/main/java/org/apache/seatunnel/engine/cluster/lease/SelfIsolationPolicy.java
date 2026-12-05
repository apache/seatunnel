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

import org.apache.seatunnel.api.annotation.Experimental;

import java.util.Objects;

/**
 * Worker-side rule for leaving the cluster before the coordinator fences it.
 *
 * <p>A worker that cannot renew its lease must stop its tasks and wait to register again, so a
 * network partition cannot leave two process groups running the same pipeline. The threshold is
 * strictly below the coordinator's fence timeout; {@link WorkerLeaseConfig} documents the
 * inequality.
 */
@Experimental
public final class SelfIsolationPolicy {

    private final WorkerLeaseConfig config;

    public SelfIsolationPolicy(WorkerLeaseConfig config) {
        this.config = Objects.requireNonNull(config, "config");
    }

    /** @return whether the worker must stop its tasks and enter the re-registration state */
    public boolean shouldIsolate(long nowNanos, long lastSuccessfulHeartbeatNanos) {
        if (lastSuccessfulHeartbeatNanos < 0) {
            return true;
        }
        long isolationNanos = config.selfIsolationTimeoutMillis() * 1_000_000L;
        return nowNanos - lastSuccessfulHeartbeatNanos >= isolationNanos;
    }

    /** @return worker-side timeout in milliseconds, for logging and configuration checks */
    public long isolationTimeoutMillis() {
        return config.selfIsolationTimeoutMillis();
    }
}
