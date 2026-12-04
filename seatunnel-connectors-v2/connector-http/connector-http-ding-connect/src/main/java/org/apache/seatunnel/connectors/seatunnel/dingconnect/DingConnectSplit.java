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
package org.apache.seatunnel.connectors.seatunnel.dingconnect;

import org.apache.seatunnel.api.source.SourceSplit;

import java.time.Instant;

/**
 * Immutable position in one catalog traversal, without response data or credentials.
 *
 * <p>A partially emitted resource carries a fingerprint of the complete provider array. A
 * re-fetched array can provide the remaining rows only after that fingerprint is checked.
 */
final class DingConnectSplit implements SourceSplit {
    private static final long serialVersionUID = 1L;

    final String scope;
    final int resourceIndex;
    final Instant windowEnd;
    final int published;
    final String fingerprint;

    private DingConnectSplit(
            String scope, int resourceIndex, Instant windowEnd, int published, String fingerprint) {
        this.scope = scope;
        this.resourceIndex = resourceIndex;
        this.windowEnd = windowEnd;
        this.published = published;
        this.fingerprint = fingerprint;
    }

    static DingConnectSplit first(DingConnectConfig options) {
        Instant upper = options.configuredEnd == null ? Instant.now() : options.configuredEnd;
        if (options.resources.contains(DingConnectResource.PROMOTIONS)
                && options.windowStart.isAfter(upper)) {
            throw DingConnectConfig.invalid(
                    "end_date", "effective upper bound precedes start_date");
        }
        return new DingConnectSplit(options.scope, 0, upper, 0, null);
    }

    @Override
    public String splitId() {
        return "ding-connect-catalog";
    }

    boolean terminal(DingConnectConfig options) {
        return resourceIndex == options.resources.size();
    }

    DingConnectResource resource(DingConnectConfig options) {
        return options.resources.get(resourceIndex);
    }

    DingConnectSplit partial(String pageFingerprint, int count) {
        return new DingConnectSplit(scope, resourceIndex, windowEnd, count, pageFingerprint);
    }

    DingConnectSplit advance() {
        return new DingConnectSplit(scope, resourceIndex + 1, windowEnd, 0, null);
    }

    /**
     * Rejects mismatched job scope or inconsistent progress before any request is sent.
     *
     * <p>A completed resource carries no partial-row offset or response fingerprint.
     */
    void validate(DingConnectConfig options) {
        if (!options.scope.equals(scope)) {
            throw DingConnectConfig.invalid("checkpoint", "read scope changed");
        }
        if (windowEnd == null
                || (options.configuredEnd != null && !options.configuredEnd.equals(windowEnd))
                || (options.resources.contains(DingConnectResource.PROMOTIONS)
                        && options.windowStart.isAfter(windowEnd))
                || resourceIndex < 0
                || resourceIndex > options.resources.size()
                || published < 0
                || published >= DingConnectPage.MAX_ROWS
                || (resourceIndex == options.resources.size() && published != 0)
                || (published == 0 && fingerprint != null)
                || (published > 0
                        && (fingerprint == null || !fingerprint.matches("[0-9a-f]{64}")))) {
            throw DingConnectConfig.invalid("checkpoint", "invalid saved catalog position");
        }
    }
}
