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
 * Timing policy for worker registration, heartbeat renewal and lease expiry.
 *
 * <p>The defaults follow the design's fast-failure inequality: a worker stops its own tasks after
 * {@code selfIsolationRatio × leaseTimeout} without a successful heartbeat, which must stay below
 * the coordinator's {@code leaseTimeout + expirySafetyMargin}. Otherwise both sides could act on
 * the same worker at the same time.
 */
@Experimental
public final class WorkerLeaseConfig {

    public static final long DEFAULT_LEASE_TIMEOUT_MILLIS = 60_000L;
    public static final double DEFAULT_SELF_ISOLATION_RATIO = 0.8d;
    public static final int DEFAULT_RPC_FAILURE_THRESHOLD = 2;
    public static final long DEFAULT_EXPIRY_SAFETY_MARGIN_MILLIS = 1_000L;

    private final long leaseTimeoutMillis;
    private final double selfIsolationRatio;
    private final int rpcFailureThreshold;
    private final long expirySafetyMarginMillis;

    public WorkerLeaseConfig(
            long leaseTimeoutMillis,
            double selfIsolationRatio,
            int rpcFailureThreshold,
            long expirySafetyMarginMillis) {
        if (leaseTimeoutMillis <= 0) {
            throw new IllegalArgumentException(
                    "leaseTimeoutMillis must be positive, got " + leaseTimeoutMillis);
        }
        if (selfIsolationRatio <= 0 || selfIsolationRatio >= 1) {
            throw new IllegalArgumentException(
                    "selfIsolationRatio must be in (0, 1), got " + selfIsolationRatio);
        }
        if (rpcFailureThreshold <= 0) {
            throw new IllegalArgumentException(
                    "rpcFailureThreshold must be positive, got " + rpcFailureThreshold);
        }
        if (expirySafetyMarginMillis < 0) {
            throw new IllegalArgumentException(
                    "expirySafetyMarginMillis must be non-negative, got "
                            + expirySafetyMarginMillis);
        }
        this.leaseTimeoutMillis = leaseTimeoutMillis;
        this.selfIsolationRatio = selfIsolationRatio;
        this.rpcFailureThreshold = rpcFailureThreshold;
        this.expirySafetyMarginMillis = expirySafetyMarginMillis;
    }

    /** @return defaults for the quorum control plane */
    public static WorkerLeaseConfig defaults() {
        return new WorkerLeaseConfig(
                DEFAULT_LEASE_TIMEOUT_MILLIS,
                DEFAULT_SELF_ISOLATION_RATIO,
                DEFAULT_RPC_FAILURE_THRESHOLD,
                DEFAULT_EXPIRY_SAFETY_MARGIN_MILLIS);
    }

    public long getLeaseTimeoutMillis() {
        return leaseTimeoutMillis;
    }

    public double getSelfIsolationRatio() {
        return selfIsolationRatio;
    }

    public int getRpcFailureThreshold() {
        return rpcFailureThreshold;
    }

    public long getExpirySafetyMarginMillis() {
        return expirySafetyMarginMillis;
    }

    /** @return worker-side timeout after which it must stop its own tasks */
    public long selfIsolationTimeoutMillis() {
        return (long) (leaseTimeoutMillis * selfIsolationRatio);
    }

    /** @return coordinator-side timeout before it fences the worker */
    public long fenceTimeoutMillis() {
        return leaseTimeoutMillis + expirySafetyMarginMillis;
    }

    @Override
    public boolean equals(Object o) {
        if (this == o) {
            return true;
        }
        if (!(o instanceof WorkerLeaseConfig)) {
            return false;
        }
        WorkerLeaseConfig that = (WorkerLeaseConfig) o;
        return leaseTimeoutMillis == that.leaseTimeoutMillis
                && Double.compare(selfIsolationRatio, that.selfIsolationRatio) == 0
                && rpcFailureThreshold == that.rpcFailureThreshold
                && expirySafetyMarginMillis == that.expirySafetyMarginMillis;
    }

    @Override
    public int hashCode() {
        return Objects.hash(
                leaseTimeoutMillis,
                selfIsolationRatio,
                rpcFailureThreshold,
                expirySafetyMarginMillis);
    }

    @Override
    public String toString() {
        return "WorkerLeaseConfig{leaseTimeoutMillis="
                + leaseTimeoutMillis
                + ", selfIsolationRatio="
                + selfIsolationRatio
                + ", rpcFailureThreshold="
                + rpcFailureThreshold
                + ", expirySafetyMarginMillis="
                + expirySafetyMarginMillis
                + '}';
    }
}
