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

package org.apache.seatunnel.engine.cluster.committer;

import org.apache.seatunnel.api.annotation.Experimental;
import org.apache.seatunnel.engine.cluster.exception.ClusterUnavailableException;
import org.apache.seatunnel.engine.cluster.metadata.MetadataRecord;

import java.util.List;
import java.util.Objects;
import java.util.concurrent.Semaphore;
import java.util.concurrent.TimeUnit;

/**
 * Backpressure decorator for {@link MetadataCommitter}.
 *
 * <p>Metadata writes are small but not free: an unbounded number of concurrent submissions can
 * exhaust a controller during a checkpoint storm or a burst of job submissions. This decorator
 * bounds the number of in-flight commits. Callers either block up to a timeout or fail fast,
 * according to policy, so the pressure reaches the producer instead of the controller's heap.
 */
@Experimental
public final class BoundedMetadataCommitter implements MetadataCommitter {

    /** What a caller does when no commit slot is available. */
    public enum OverflowPolicy {
        /** Wait up to the timeout for a slot, then fail. */
        BLOCK,
        /** Fail immediately when no slot is available. */
        FAIL_FAST
    }

    private final MetadataCommitter delegate;
    private final Semaphore slots;
    private final int maxInFlight;
    private final OverflowPolicy overflowPolicy;
    private final long acquireTimeoutMillis;

    public BoundedMetadataCommitter(
            MetadataCommitter delegate,
            int maxInFlight,
            OverflowPolicy overflowPolicy,
            long acquireTimeoutMillis) {
        this.delegate = Objects.requireNonNull(delegate, "delegate");
        if (maxInFlight <= 0) {
            throw new IllegalArgumentException("maxInFlight must be positive, got " + maxInFlight);
        }
        if (acquireTimeoutMillis < 0) {
            throw new IllegalArgumentException(
                    "acquireTimeoutMillis must be non-negative, got " + acquireTimeoutMillis);
        }
        this.slots = new Semaphore(maxInFlight);
        this.maxInFlight = maxInFlight;
        this.overflowPolicy = Objects.requireNonNull(overflowPolicy, "overflowPolicy");
        this.acquireTimeoutMillis = acquireTimeoutMillis;
    }

    @Override
    public void commit(List<MetadataRecord> records) {
        boolean acquired;
        try {
            acquired =
                    overflowPolicy == OverflowPolicy.FAIL_FAST
                            ? slots.tryAcquire()
                            : slots.tryAcquire(acquireTimeoutMillis, TimeUnit.MILLISECONDS);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new ClusterUnavailableException(
                    "Interrupted while waiting for metadata commit capacity", e);
        }
        if (!acquired) {
            throw new ClusterUnavailableException(
                    "Metadata commit queue is full ("
                            + slots.availablePermits()
                            + " permits free); retry after the control plane catches up");
        }
        try {
            delegate.commit(records);
        } finally {
            slots.release();
        }
    }

    /** @return commits currently holding a slot */
    public int inFlight() {
        return maxInFlight - slots.availablePermits();
    }
}
