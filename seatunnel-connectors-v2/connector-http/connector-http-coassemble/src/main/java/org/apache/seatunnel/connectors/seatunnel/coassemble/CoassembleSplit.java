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
package org.apache.seatunnel.connectors.seatunnel.coassemble;

import org.apache.seatunnel.api.source.SourceSplit;

import java.io.Serializable;
import java.util.HashSet;
import java.util.Set;

/**
 * Stores the bounded course scan and its current tracking position.
 *
 * <p>Page fingerprints validate replay without storing credentials or learner records.
 */
final class CoassembleSplit implements SourceSplit {
    private static final long serialVersionUID = 1L;

    private final String scope;

    final Position primary = new Position();
    final Position secondary = new Position();
    boolean parentStarted;
    boolean finished;
    int acceptedPages;

    CoassembleSplit(String scope) {
        this.scope = scope;
    }

    @Override
    public String splitId() {
        return "coassemble-workspace";
    }

    /**
     * Makes a detached copy of positions and fingerprints.
     *
     * <p>The engine may serialize it after the source has already advanced.
     */
    CoassembleSplit copy() {
        CoassembleSplit saved = new CoassembleSplit(scope);
        saved.parentStarted = parentStarted;
        saved.finished = finished;
        saved.acceptedPages = acceptedPages;
        saved.primary.copyFrom(primary);
        saved.secondary.copyFrom(secondary);
        return saved;
    }

    /**
     * Validates the saved workspace and traversal before starting any network request.
     *
     * <p>The contents of each pinned page are checked when its response is replayed.
     */
    void validate(CoassembleConfig config) {
        if (!config.scope.equals(scope)) {
            throw failure("credential, resource, deleted course, or paging scope changed");
        }
        if (acceptedPages < primary.confirmed() + secondary.confirmed()
                || acceptedPages > config.scanPages) {
            throw failure("invalid scan position");
        }
        primary.validate(config);
        secondary.validate(config);
        if (finished && (!primary.initial() || !secondary.initial() || parentStarted)
                || !parentStarted && !secondary.initial()
                || parentStarted
                        && (primary.digest == null
                                || primary.row >= config.pageSize
                                || !config.resources.contains(CoassembleResource.TRACKINGS))) {
            throw failure("invalid course or tracking position");
        }
    }

    private static boolean validHash(String value) {
        return value != null
                && value.length() == 64
                && value.chars().allMatch(c -> c >= '0' && c <= '9' || c >= 'a' && c <= 'f');
    }

    private static CoassembleResource.Failure failure(String reason) {
        return new CoassembleResource.Failure("checkpoint", reason);
    }

    /**
     * Identifies a page, the published prefix and previous page fingerprints for a collection.
     *
     * <p>The tracking position and its page history reset for each course.
     */
    static final class Position implements Serializable {
        private static final long serialVersionUID = 1L;

        int page;
        int row;
        String digest;
        final Set<String> previous = new HashSet<>();

        int confirmed() {
            return page + (digest == null ? 0 : 1);
        }

        boolean initial() {
            return page == 0 && row == 0 && digest == null && previous.isEmpty();
        }

        void copyFrom(Position old) {
            page = old.page;
            row = old.row;
            digest = old.digest;
            previous.addAll(old.previous);
        }

        void validate(CoassembleConfig config) {
            if (page < 0
                    || page >= config.maxPages
                    || row < 0
                    || row > config.pageSize
                    || digest == null && row != 0
                    || digest != null && !validHash(digest)
                    || previous.size() != page
                    || previous.stream().anyMatch(value -> !validHash(value))) {
                throw failure("invalid saved page or row");
            }
        }

        void advance() {
            previous.add(digest);
            ++page;
            row = 0;
            digest = null;
        }

        void reset() {
            page = 0;
            row = 0;
            digest = null;
            previous.clear();
        }
    }
}
