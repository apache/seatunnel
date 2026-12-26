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
package org.apache.seatunnel.connectors.seatunnel.drift;

import org.apache.seatunnel.api.source.SourceSplit;

import java.io.Serializable;
import java.nio.charset.StandardCharsets;
import java.util.HashSet;
import java.util.Set;

/**
 * Saves the exact top-level and optional message-page progress of a Drift scan.
 *
 * <p>Each partial page is bound to its complete canonical response digest. The original
 * conversation page is reverified before a restored message request.
 */
final class DriftSplit implements SourceSplit {
    private static final long serialVersionUID = 1L;
    private static final String ID = "drift-single-scan";
    final String scope;
    int resourceIndex;
    final Position top = new Position();
    final Position child = new Position();
    Long conversationId;
    int parentCount;

    DriftSplit(String scope) {
        this.scope = scope;
    }

    @Override
    public String splitId() {
        return ID;
    }

    /**
     * Validates detached state before allowing any provider request.
     *
     * <p>Only the messages stream can retain both a verified parent and a child cursor.
     */
    void validate(DriftConfig config) {
        if (!config.scope.equals(scope)
                || resourceIndex < 0
                || resourceIndex > config.resources.size()
                || parentCount < 0
                || parentCount > config.maxMessageConversations
                || !top.valid(config)
                || !child.valid(config)) {
            throw DriftConfig.invalid("checkpoint scope or position");
        }
        boolean terminal = resourceIndex == config.resources.size();
        boolean message =
                !terminal && config.resources.get(resourceIndex) == DriftResource.MESSAGES;
        boolean activeParent = conversationId != null;
        if ((terminal && !top.empty())
                || (!message && (activeParent || parentCount != 0 || !child.empty()))
                || (!activeParent && !child.empty())
                || (activeParent
                        && (conversationId <= 0
                                || top.digest == null
                                || parentCount >= config.maxMessageConversations))
                || (child.row == 0) != (child.digest == null)
                || (!activeParent && (top.row == 0) != (top.digest == null))) {
            throw DriftConfig.invalid("checkpoint scope or position");
        }
    }

    DriftSplit copy() {
        DriftSplit snapshot = new DriftSplit(scope);
        snapshot.resourceIndex = resourceIndex;
        snapshot.top.copyFrom(top);
        snapshot.child.copyFrom(child);
        snapshot.conversationId = conversationId;
        snapshot.parentCount = parentCount;
        return snapshot;
    }

    /**
     * Retains one native traversal cursor and the IDs of its preceding cursor transitions.
     *
     * <p>Only digests enter the cursor history. Its size is bounded by the configured page limit.
     */
    static final class Position implements Serializable {
        private static final long serialVersionUID = 1L;
        String cursor;
        int pageCount;
        int row;
        String digest;
        private final Set<String> visited = new HashSet<>();

        void verifyNext(String next, DriftResource resource) {
            if (next != null && visited.contains(hash(next))) {
                throw resource.failure("continuation cursor repeats an earlier page");
            }
        }

        void advance(String next) {
            cursor = next;
            visited.add(hash(next));
            ++pageCount;
            row = 0;
            digest = null;
        }

        void clear() {
            cursor = null;
            pageCount = 0;
            row = 0;
            digest = null;
            visited.clear();
        }

        boolean empty() {
            return pageCount == 0 && row == 0 && digest == null;
        }

        private boolean valid(DriftConfig config) {
            return pageCount >= 0
                    && pageCount <= config.maxPages
                    && row >= 0
                    && row < config.maxRows
                    && (digest == null || validDigest(digest))
                    && visited.size() == pageCount
                    && visited.stream().allMatch(Position::validDigest)
                    && (pageCount == 0
                            ? cursor == null
                            : cursor != null
                                    && cursor.length() <= DriftPagination.MAX_QUERY
                                    && visited.contains(hash(cursor)));
        }

        private void copyFrom(Position source) {
            cursor = source.cursor;
            pageCount = source.pageCount;
            row = source.row;
            digest = source.digest;
            visited.addAll(source.visited);
        }

        private static String hash(String value) {
            return DriftConfig.fingerprint(value.getBytes(StandardCharsets.UTF_8));
        }

        private static boolean validDigest(String value) {
            return value != null && value.matches("[A-Za-z0-9_-]{43}");
        }
    }
}
