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
package org.apache.seatunnel.connectors.seatunnel.docuseal;

import org.apache.seatunnel.api.source.SourceSplit;

import java.time.Instant;

/**
 * Retains the update window and the exact published progress of a single scan.
 *
 * <p>A partial page is reread with the same cursor and compared with its saved digest.
 */
final class DocuSealSplit implements SourceSplit {
    private static final long serialVersionUID = 1L;
    private static final String ID = "docuseal-single-scan";
    final String scope;
    final Instant end;
    int resourceIndex;
    Long afterId;
    // The current collection's ID order is ascending (1), descending (-1), or unknown (0).
    int direction;
    int pageCount;
    int row;
    String digest;

    DocuSealSplit(String scope, Instant end) {
        this.scope = scope;
        this.end = end;
    }

    @Override
    public String splitId() {
        return ID;
    }

    /**
     * Rejects incompatible scan bounds and malformed progress before any provider request.
     *
     * <p>A terminal split cannot retain an active page or continuation.
     */
    void validate(DocuSealConfig config) {
        if (!config.scope.equals(scope)
                || end == null
                || config.end != null && !config.end.equals(end)
                || resourceIndex < 0
                || resourceIndex > config.resources.size()
                || row < 0
                || row >= config.pageSize
                || pageCount < 0
                || pageCount > config.maxPages
                || direction < -1
                || direction > 1
                || (row == 0) != (digest == null)
                || digest != null && !digest.matches("[A-Za-z0-9_-]{43}")
                || (pageCount == 0) != (afterId == null)
                || afterId == null && direction != 0
                || afterId != null && afterId <= 0) {
            throw DocuSealConfig.invalid("checkpoint scope or position");
        }
        boolean terminal = resourceIndex == config.resources.size();
        if (terminal && (afterId != null || row != 0)
                || !terminal && !end.isAfter(config.start)
                || pageCount == config.maxPages && row > 0) {
            throw DocuSealConfig.invalid("checkpoint resource position");
        }
    }

    DocuSealSplit copy() {
        DocuSealSplit snapshot = new DocuSealSplit(scope, end);
        snapshot.resourceIndex = resourceIndex;
        snapshot.afterId = afterId;
        snapshot.direction = direction;
        snapshot.pageCount = pageCount;
        snapshot.row = row;
        snapshot.digest = digest;
        return snapshot;
    }
}
