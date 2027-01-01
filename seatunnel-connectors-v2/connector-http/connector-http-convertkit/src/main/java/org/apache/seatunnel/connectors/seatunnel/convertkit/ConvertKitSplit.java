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
package org.apache.seatunnel.connectors.seatunnel.convertkit;

import org.apache.seatunnel.api.source.SourceSplit;

import java.io.Serializable;
import java.util.HashSet;
import java.util.Set;

/**
 * Captures the active resource and its parent and child cursor positions.
 *
 * <p>The original parent page is reread and verified before deriving the child endpoint on restore.
 */
final class ConvertKitSplit implements SourceSplit {
    private static final long serialVersionUID = 1L;

    private final String scope;
    private final int resourceCount;
    int resourceIndex;
    int acceptedPages;
    Position outer = new Position();
    Position child = new Position();

    ConvertKitSplit(ConvertKitConfig config) {
        this(config.scope, config.resources.size());
    }

    private ConvertKitSplit(String scope, int resourceCount) {
        this.scope = scope;
        this.resourceCount = resourceCount;
    }

    @Override
    public String splitId() {
        return "convertkit-v4-scan";
    }

    boolean finished() {
        return resourceIndex == resourceCount;
    }

    /**
     * Copies both pending cursor chains for a detached checkpoint.
     *
     * <p>The engine may hold the returned object while additional rows are being published.
     */
    ConvertKitSplit copy() {
        ConvertKitSplit copy = new ConvertKitSplit(scope, resourceCount);
        copy.resourceIndex = resourceIndex;
        copy.acceptedPages = acceptedPages;
        copy.outer = outer.copy();
        copy.child = child.copy();
        return copy;
    }

    /**
     * Rejects a mismatched or inconsistent traversal before any provider request.
     *
     * <p>A valid saved digest still has to match the reread page during recovery.
     */
    void validate(ConvertKitConfig config) {
        if (!config.scope.equals(scope)) {
            throw new ConvertKitException(
                    "checkpoint credential, account or collection scope changed");
        }
        if (resourceCount != config.resources.size()
                || resourceIndex < 0
                || resourceIndex > resourceCount
                || outer == null
                || child == null
                || !outer.valid(config)
                || !child.valid(config)
                || acceptedPages > config.scanPages
                || acceptedPages < outer.confirmedPages() + child.confirmedPages()) {
            throw new ConvertKitException("invalid checkpoint resource or cursor position");
        }
        if (finished()
                ? !outer.initial() || !child.initial()
                : (!child.initial()
                        && (config.resources.get(resourceIndex).parent == null
                                || outer.digest == null))) {
            throw new ConvertKitException("invalid checkpoint parent or completed position");
        }
    }

    void nextResource() {
        ++resourceIndex;
        outer = new Position();
        child = new Position();
    }

    static boolean validCursor(String cursor) {
        return cursor != null
                && !cursor.isBlank()
                && cursor.length() <= 2048
                && cursor.codePoints()
                        .noneMatch(c -> Character.isISOControl(c) || c >= 0xd800 && c <= 0xdfff);
    }

    /**
     * Holds one offset within a cursor chain and opaque continuation history.
     *
     * <p>Only the requested cursor is retained verbatim. Prior cursors are hashed for cycle checks.
     */
    static final class Position implements Serializable {
        private static final long serialVersionUID = 1L;

        String cursor;
        int page;
        int row;
        String digest;
        final Set<String> seen = new HashSet<>();

        Position copy() {
            Position copy = new Position();
            copy.cursor = cursor;
            copy.page = page;
            copy.row = row;
            copy.digest = digest;
            copy.seen.addAll(seen);
            return copy;
        }

        boolean initial() {
            return page == 0 && cursor == null && row == 0 && digest == null;
        }

        int confirmedPages() {
            return page + (digest == null ? 0 : 1);
        }

        boolean valid(ConvertKitConfig config) {
            return page >= 0
                    && page < config.maxPages
                    && row >= 0
                    && row <= config.pageSize
                    && (digest == null ? row == 0 : isHex(digest))
                    && (cursor == null
                            ? page == 0
                            : validCursor(cursor) && seen.contains(ConvertKitConfig.hash(cursor)))
                    && seen.size() == page
                    && seen.stream().allMatch(Position::isHex);
        }

        void advance(String next) {
            seen.add(ConvertKitConfig.hash(next));
            cursor = next;
            ++page;
            row = 0;
            digest = null;
        }

        private static boolean isHex(String value) {
            return value != null
                    && value.length() == 64
                    && value.chars().allMatch(c -> c >= '0' && c <= '9' || c >= 'a' && c <= 'f');
        }
    }
}
