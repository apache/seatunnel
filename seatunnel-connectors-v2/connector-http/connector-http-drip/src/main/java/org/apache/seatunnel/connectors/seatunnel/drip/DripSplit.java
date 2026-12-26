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
package org.apache.seatunnel.connectors.seatunnel.drip;

import org.apache.seatunnel.api.source.SourceSplit;

import java.io.Serializable;
import java.util.HashSet;
import java.util.List;

/**
 * Immutable Drip scan state for account discovery, ordered scope traversal and page recovery.
 *
 * <p>Only the discovered account IDs, bounded page state and scope digest are retained.
 */
final class DripSplit implements SourceSplit {
    private static final long serialVersionUID = 1L;
    static final int MAX_ACCOUNTS = 10000;

    final String scope;
    final List<String> accounts;
    final int viewIndex;
    final int accountIndex;
    final int requests;
    final Position position;

    private DripSplit(
            String scope,
            List<String> accounts,
            int viewIndex,
            int accountIndex,
            int requests,
            Position position) {
        this.scope = scope;
        this.accounts = accounts;
        this.viewIndex = viewIndex;
        this.accountIndex = accountIndex;
        this.requests = requests;
        this.position = position;
    }

    static DripSplit first(DripConfig config) {
        return new DripSplit(
                config.scope, List.of(), config.discoverAccounts ? -1 : 0, 0, 0, Position.first());
    }

    @Override
    public String splitId() {
        return "drip-resource-scan";
    }

    boolean terminal(DripConfig config) {
        return viewIndex == config.views.size();
    }

    DripResource resource(DripConfig config) {
        return viewIndex == -1 ? DripResource.ACCOUNTS : config.views.get(viewIndex);
    }

    String account(DripConfig config) {
        return resource(config).accountScoped ? accounts.get(accountIndex) : null;
    }

    DripSplit partial(String fingerprint, int published) {
        Position progress =
                new Position(
                        position.page,
                        position.rowsBefore,
                        position.expectedRows,
                        position.expectedPages,
                        position.previousKeys,
                        published,
                        fingerprint);
        return new DripSplit(scope, accounts, viewIndex, accountIndex, requests, progress);
    }

    DripSplit nextPage(long observed, long total, int pages, List<String> keys) {
        Position progress =
                new Position(position.page + 1, observed, total, pages, List.copyOf(keys), 0, null);
        return new DripSplit(scope, accounts, viewIndex, accountIndex, requests + 1, progress);
    }

    /**
     * Moves to a different account, resource or terminal position after the current page is
     * emitted.
     *
     * <p>The discovered account list excludes response bodies and is reused without refetching the
     * parent when restoring a child.
     */
    DripSplit advance(DripConfig config, List<String> discovered) {
        List<String> nextAccounts = viewIndex == -1 ? List.copyOf(discovered) : accounts;
        if (viewIndex >= 0
                && resource(config).accountScoped
                && accountIndex + 1 < nextAccounts.size()) {
            return new DripSplit(
                    scope,
                    nextAccounts,
                    viewIndex,
                    accountIndex + 1,
                    requests + 1,
                    Position.first());
        }
        int nextView = viewIndex + 1;
        while (nextView < config.views.size()
                && config.views.get(nextView).accountScoped
                && nextAccounts.isEmpty()) {
            nextView++;
        }
        return new DripSplit(scope, nextAccounts, nextView, 0, requests + 1, Position.first());
    }

    /**
     * Validates restored scope, progress bounds and account IDs before opening any HTTP request.
     *
     * <p>No unvalidated state can provide an account segment.
     */
    void validate(DripConfig config) {
        if (!config.scope.equals(scope)) {
            throw DripConfig.invalid("checkpoint", "read scope changed");
        }
        if (viewIndex < -1
                || viewIndex > config.views.size()
                || requests < 0
                || requests > config.maxRequests
                || accounts == null
                || accounts.size() > MAX_ACCOUNTS
                || accounts.stream().anyMatch(id -> !DripResource.validAccountId(id))
                || new HashSet<>(accounts).size() != accounts.size()
                || accountIndex < 0
                || (viewIndex == -1
                        && (!config.discoverAccounts || !accounts.isEmpty() || requests != 0))
                || position == null
                || !position.valid()) {
            throw DripConfig.invalid("checkpoint", "invalid saved Drip scan position");
        }
        if (terminal(config)) {
            if (accountIndex != 0 || position.page != 1 || position.published != 0) {
                throw DripConfig.invalid("checkpoint", "invalid terminal position");
            }
            return;
        }
        DripResource resource = resource(config);
        if ((resource.accountScoped && accountIndex >= accounts.size())
                || (!resource.accountScoped && accountIndex != 0)
                || (!resource.paged && position.page != 1)
                || (position.published
                        >= (resource.paged
                                ? resource.effectiveSize(config.pageSize)
                                : DripPage.MAX_ROWS))) {
            throw DripConfig.invalid("checkpoint", "invalid saved resource position");
        }
    }

    /**
     * Serializable position within a single account and resource.
     *
     * <p>The previous page's hashed identities detect overlap without serializing raw records.
     */
    static final class Position implements Serializable {
        private static final long serialVersionUID = 1L;

        final int page;
        final long rowsBefore;
        final long expectedRows;
        final int expectedPages;
        final List<String> previousKeys;
        final int published;
        final String fingerprint;

        private Position(
                int page,
                long rowsBefore,
                long expectedRows,
                int expectedPages,
                List<String> previousKeys,
                int published,
                String fingerprint) {
            this.page = page;
            this.rowsBefore = rowsBefore;
            this.expectedRows = expectedRows;
            this.expectedPages = expectedPages;
            this.previousKeys = previousKeys;
            this.published = published;
            this.fingerprint = fingerprint;
        }

        private static Position first() {
            return new Position(1, 0L, -1L, 0, List.of(), 0, null);
        }

        private boolean valid() {
            if (published < 0
                    || (published == 0 && fingerprint != null)
                    || (published > 0
                            && (fingerprint == null || !fingerprint.matches("[0-9a-f]{64}")))
                    || previousKeys == null
                    || previousKeys.size() > 1000) {
                return false;
            }
            if (page == 1) {
                return expectedRows == -1
                        && expectedPages == 0
                        && rowsBefore == 0
                        && previousKeys.isEmpty();
            }
            return page > 1
                    && page <= expectedPages
                    && rowsBefore > 0
                    && rowsBefore < expectedRows
                    && !previousKeys.isEmpty()
                    && previousKeys.stream()
                            .allMatch(key -> key != null && key.matches("[0-9a-f]{64}"));
        }
    }
}
