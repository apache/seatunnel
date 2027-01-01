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
package org.apache.seatunnel.connectors.seatunnel.coinapi;

import org.apache.seatunnel.api.source.SourceSplit;

import java.io.Serializable;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayDeque;
import java.util.Deque;

/**
 * Stores the active history interval, deferred right halves and the published row.
 *
 * <p>The upper bound and accepted raw page fingerprint stay stable across recovery.
 */
final class CoinApiSplit implements SourceSplit {
    private static final long serialVersionUID = 1L;
    private static final int MAX_DEPTH = 40;

    private final String scope;
    private final int resourceCount;
    final Instant upperBound;
    private final Deque<Slice> pending = new ArrayDeque<>();

    Slice current;
    int resourceIndex;
    int windowsRead;
    int row;
    String digest;

    CoinApiSplit(CoinApiConfig config, Instant upperBound) {
        this(config.scope, config.resources.size(), upperBound);
        if (config.start.equals(upperBound)) {
            resourceIndex = resourceCount;
        } else {
            current = window(config.start, config.sliceSeconds);
        }
    }

    private CoinApiSplit(String scope, int resourceCount, Instant upperBound) {
        this.scope = scope;
        this.resourceCount = resourceCount;
        this.upperBound = upperBound;
    }

    @Override
    public String splitId() {
        return "coinapi-history";
    }

    boolean finished() {
        return resourceIndex == resourceCount;
    }

    /**
     * Splits a saturated request into adjacent intervals in chronological order.
     *
     * <p>The .NET timestamp precision used by the API admits at most a 100-nanosecond minimum.
     */
    void bisect(CoinApiResource resource) {
        long ticks = Duration.between(current.start, current.end).toNanos() / 100;
        if (ticks <= 1 || pending.size() >= MAX_DEPTH) {
            throw resource.failure("response reaches limit at the minimum time slice");
        }
        Instant middle = current.start.plusNanos((ticks / 2) * 100);
        pending.addFirst(new Slice(middle, current.end));
        current = new Slice(current.start, middle);
    }

    /**
     * Advances to a pending right half, the next initial interval, or the next resource.
     *
     * <p>Every finished resource has consumed the complete configured time interval.
     */
    void advance(CoinApiConfig config) {
        if (!pending.isEmpty()) {
            current = pending.removeFirst();
        } else if (current.end.isBefore(upperBound)) {
            current = window(current.end, config.sliceSeconds);
        } else {
            ++resourceIndex;
            current = finished() ? null : window(config.start, config.sliceSeconds);
        }
        row = 0;
        digest = null;
    }

    /**
     * Copies the cursor and its queue without capturing any response or credential values.
     *
     * <p>Slice bounds are immutable and safe to share with the detached checkpoint.
     */
    CoinApiSplit copy() {
        CoinApiSplit checkpoint = new CoinApiSplit(scope, resourceCount, upperBound);
        checkpoint.pending.addAll(pending);
        checkpoint.current = current;
        checkpoint.resourceIndex = resourceIndex;
        checkpoint.windowsRead = windowsRead;
        checkpoint.row = row;
        checkpoint.digest = digest;
        return checkpoint;
    }

    /**
     * Validates scan scope, counters and the contiguous outstanding intervals.
     *
     * <p>A pinned response is subsequently compared against its raw fingerprint before replay.
     */
    void validate(CoinApiConfig config) {
        if (!config.scope.equals(scope)) {
            throw checkpointFailure("credential, symbol, resource, or time scope changed");
        }
        if (resourceCount != config.resources.size()
                || resourceIndex < 0
                || resourceIndex > resourceCount
                || upperBound == null
                || upperBound.isBefore(config.start)
                || upperBound.getNano() % 100 != 0
                || config.end != null && !upperBound.equals(config.end)
                || windowsRead < 0
                || windowsRead > config.maxWindows
                || pending.size() > MAX_DEPTH
                || row < 0
                || row >= config.limit
                || digest == null && row != 0
                || digest != null && (windowsRead == 0 || !validHash(digest))) {
            throw checkpointFailure("invalid window or publication position");
        }
        if (finished()) {
            if (current != null || digest != null || !pending.isEmpty()) {
                throw checkpointFailure("invalid completed position");
            }
            return;
        }
        if (current == null || windowsRead < pending.size()) {
            throw checkpointFailure("missing active interval or invalid subdivision count");
        }
        if (!validSlice(current, config, upperBound)) {
            throw checkpointFailure("invalid active interval");
        }
        Instant nextStart = current.end;
        for (Slice slice : pending) {
            if (!validSlice(slice, config, upperBound) || !slice.start.equals(nextStart)) {
                throw checkpointFailure("noncontiguous deferred interval");
            }
            nextStart = slice.end;
        }
    }

    private Slice window(Instant start, int widthSeconds) {
        Instant end = start.plusSeconds(widthSeconds);
        return new Slice(start, end.isBefore(upperBound) ? end : upperBound);
    }

    private static boolean validSlice(Slice slice, CoinApiConfig config, Instant upper) {
        return slice.start != null
                && slice.end != null
                && !slice.start.isBefore(config.start)
                && !slice.end.isAfter(upper)
                && slice.start.isBefore(slice.end)
                && slice.start.getNano() % 100 == 0
                && slice.end.getNano() % 100 == 0
                && !slice.start.plusSeconds(config.sliceSeconds).isBefore(slice.end);
    }

    private static boolean validHash(String value) {
        return value.length() == 64
                && value.chars().allMatch(c -> c >= '0' && c <= '9' || c >= 'a' && c <= 'f');
    }

    private static CoinApiResource.Failure checkpointFailure(String reason) {
        return new CoinApiResource.Failure("checkpoint", reason);
    }

    /**
     * Holds inclusive start and exclusive end instants for one immutable interval.
     *
     * <p>Adjacent intervals share one boundary and have no overlapping output rows.
     */
    static final class Slice implements Serializable {
        private static final long serialVersionUID = 1L;
        final Instant start;
        final Instant end;

        Slice(Instant start, Instant end) {
            this.start = start;
            this.end = end;
        }
    }
}
