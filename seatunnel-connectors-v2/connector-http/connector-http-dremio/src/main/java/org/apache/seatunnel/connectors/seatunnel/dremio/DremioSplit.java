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
package org.apache.seatunnel.connectors.seatunnel.dremio;

import org.apache.seatunnel.api.source.SourceSplit;

/**
 * Immutable position in one unpaged catalog response.
 *
 * <p>Only the accepted scope, emitted count and fingerprint survive partial recovery.
 */
final class DremioSplit implements SourceSplit {
    private static final long serialVersionUID = 1L;

    final String scope;
    final boolean complete;
    final int published;
    final String fingerprint;

    private DremioSplit(String scope, boolean complete, int published, String fingerprint) {
        this.scope = scope;
        this.complete = complete;
        this.published = published;
        this.fingerprint = fingerprint;
    }

    static DremioSplit first(DremioConfig options) {
        return new DremioSplit(options.scope, false, 0, null);
    }

    @Override
    public String splitId() {
        return "dremio-root-catalog";
    }

    DremioSplit partial(String pageFingerprint, int count) {
        return new DremioSplit(scope, false, count, pageFingerprint);
    }

    DremioSplit advance() {
        return new DremioSplit(scope, true, 0, null);
    }

    /**
     * Checks recovered scope and position before opening a provider connection.
     *
     * <p>A terminal split cannot have a partial response offset.
     */
    void validate(DremioConfig options) {
        if (!options.scope.equals(scope)) {
            throw DremioConfig.invalid("checkpoint", "read scope changed");
        }
        if (published < 0
                || published >= DremioPage.MAX_ROWS
                || (complete && published != 0)
                || (published == 0 && fingerprint != null)
                || (published > 0
                        && (fingerprint == null || !fingerprint.matches("[0-9a-f]{64}")))) {
            throw DremioConfig.invalid("checkpoint", "invalid saved catalog position");
        }
    }
}
