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
package org.apache.seatunnel.connectors.seatunnel.deputy;

import org.apache.seatunnel.api.source.SourceSplit;

/**
 * Records the active Deputy collection and the last fully emitted page.
 *
 * <p>A partial page is restored by rereading it from the saved lower bound and checking its digest.
 */
final class DeputySplit implements SourceSplit {
    private static final long serialVersionUID = 1L;
    private static final String ID = "deputy-single-scan";
    final String scope;
    int resourceIndex;
    // A query uses last acknowledged ID as its exclusive lower bound. Direct views have no cursor.
    String afterId;
    int pageCount;
    // A mid-page snapshot stores the next row and a digest of the complete validated page.
    int row;
    String digest;

    DeputySplit(String scope) {
        this.scope = scope;
    }

    @Override
    public String splitId() {
        return ID;
    }

    /**
     * Checks scope and position before an assigned or restored scan can make a request.
     *
     * <p>A terminal position and a fresh direct view cannot retain a page cursor.
     */
    void validate(DeputyConfig config) {
        if (!config.scope.equals(scope)
                || resourceIndex < 0
                || resourceIndex > config.resources.size()
                || row < 0
                || row >= DeputyResource.NATIVE_LIMIT
                || pageCount < 0
                || pageCount > config.maxPages
                || (row == 0) != (digest == null)
                || digest != null && !digest.matches("[A-Za-z0-9_-]{43}")
                || afterId != null && !validId(afterId)) {
            throw DeputyConfig.invalid("checkpoint scope or position");
        }
        boolean query =
                resourceIndex < config.resources.size()
                        && config.resources.get(resourceIndex).query;
        if ((!query && (afterId != null || pageCount != 0))
                || query && ((pageCount == 0) != (afterId == null) || row >= config.pageSize)
                || resourceIndex == config.resources.size() && row != 0) {
            throw DeputyConfig.invalid("checkpoint resource position");
        }
    }

    private static boolean validId(String value) {
        try {
            long id = Long.parseLong(value);
            return id >= 0 && Long.toString(id).equals(value);
        } catch (NumberFormatException ex) {
            return false;
        }
    }

    DeputySplit copy() {
        DeputySplit snapshot = new DeputySplit(scope);
        snapshot.resourceIndex = resourceIndex;
        snapshot.afterId = afterId;
        snapshot.pageCount = pageCount;
        snapshot.row = row;
        snapshot.digest = digest;
        return snapshot;
    }
}
