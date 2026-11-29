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
package org.apache.seatunnel.connectors.seatunnel.adobecommerce;

import org.apache.seatunnel.api.source.SourceSplit;

import java.time.Instant;
import java.util.ArrayDeque;
import java.util.Deque;

/**
 * Durable full-page scan position, frozen window and bounded identity history without credentials.
 * Snapshots copy mutable digest/history data; the unreleased state stores only hashes and row
 * indices.
 */
final class AdobeCommerceSplit implements SourceSplit {
    private static final long serialVersionUID = 1L;
    static final int HISTORY_LIMIT = 128;
    private static final byte[] EMPTY = new byte[0];

    /**
     * The single unreleased checkpoint representation; temporary development variants have no
     * compatibility branch and snapshots retain the same fixed digest and position fields.
     */
    final int version = 1;
    /**
     * Credential-independent query signature copied on construction, so external token rotation
     * does not change the original deployment, resource order, page size or time-window scope.
     */
    final byte[] identity;
    /**
     * Coordinator-frozen exclusive end for a bounded scan, or null for a full scan. This value
     * survives even the first checkpoint taken before the reader receives its initial assignment.
     */
    final Instant end;
    /**
     * Bounded prior page identity-set hashes for this resource, copied with each snapshot. This
     * finite history detects repeated pages rather than guaranteeing all-scan deduplication.
     */
    final Deque<String> history = new ArrayDeque<>();
    /**
     * Zero-based current resource in configured order; the resources.size() sentinel is terminal
     * and must complete a restored reader without issuing another provider request.
     */
    int resource;
    /**
     * One-based provider page inside the current resource, reset when that resource completes. Its
     * admission is checked against the configured page budget before a restored request is made.
     */
    int page = 1;
    /**
     * Number of rows already accepted from the current validated page. The index advances only
     * after collect succeeds, and recovery verifies that full page before skipping this prefix.
     */
    int emitted;
    /**
     * Exact full-page content hash for a partial page, or empty when no row has been accepted. It
     * remains a 32-byte SHA-256 field and is cloned so snapshots never share mutable digest arrays.
     */
    byte[] digest = EMPTY;

    AdobeCommerceSplit(byte[] identity, Instant end) {
        this.identity = identity.clone();
        this.end = end;
    }

    AdobeCommerceSplit copy() {
        AdobeCommerceSplit state = new AdobeCommerceSplit(identity, end);
        state.resource = resource;
        state.page = page;
        state.emitted = emitted;
        state.digest = digest.clone();
        state.history.addAll(history);
        return state;
    }

    /**
     * Advances or completes the resource only after its last row has been accepted by collection.
     * The reader holds collector/state locks while resetting the partial index, digest and page
     * history.
     */
    void finish(boolean more, String fingerprint) {
        emitted = 0;
        digest = EMPTY;
        if (more) {
            page++;
            if (history.size() == HISTORY_LIMIT) {
                history.removeFirst();
            }
            history.addLast(fingerprint);
        } else {
            resource++;
            page = 1;
            history.clear();
        }
    }

    @Override
    public String splitId() {
        return "adobe-commerce-scan";
    }
}
