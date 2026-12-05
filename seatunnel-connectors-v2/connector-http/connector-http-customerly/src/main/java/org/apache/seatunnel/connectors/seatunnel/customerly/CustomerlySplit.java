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
package org.apache.seatunnel.connectors.seatunnel.customerly;

import org.apache.seatunnel.api.source.SourceSplit;

/**
 * Immutable role, list position, replay fingerprint and committed detail progress.
 *
 * <p>The minimum contact ID records the preceding page boundary. The ordinal advances even when a
 * fetched contact is earlier than the configured date and produces no output row.
 */
final class CustomerlySplit implements SourceSplit {
    private static final long serialVersionUID = 1L;

    final String scope;
    final int resourceIndex;
    final long cursor;
    final String previousPageLastId;
    final String pageFingerprint;
    final int detailIndex;
    final int requests;

    private CustomerlySplit(
            String scope,
            int resourceIndex,
            long cursor,
            String previousPageLastId,
            String pageFingerprint,
            int detailIndex,
            int requests) {
        this.scope = scope;
        this.resourceIndex = resourceIndex;
        this.cursor = cursor;
        this.previousPageLastId = previousPageLastId;
        this.pageFingerprint = pageFingerprint;
        this.detailIndex = detailIndex;
        this.requests = requests;
    }

    static CustomerlySplit first(CustomerlySourceOptions options) {
        return new CustomerlySplit(options.scope, 0, 0L, null, null, 0, 0);
    }

    @Override
    public String splitId() {
        return "customerly-contacts";
    }

    boolean terminal(CustomerlySourceOptions options) {
        return resourceIndex == options.resources.size();
    }

    CustomerlyResource resource(CustomerlySourceOptions options) {
        return options.resources.get(resourceIndex);
    }

    CustomerlySplit keepPage(String fingerprint) {
        return pageFingerprint == null
                ? new CustomerlySplit(
                        scope,
                        resourceIndex,
                        cursor,
                        previousPageLastId,
                        fingerprint,
                        0,
                        requests + 1)
                : this;
    }

    CustomerlySplit afterDetail() {
        return new CustomerlySplit(
                scope,
                resourceIndex,
                cursor,
                previousPageLastId,
                pageFingerprint,
                detailIndex + 1,
                requests + 1);
    }

    CustomerlySplit advance(CustomerlyPage page) {
        if (page.next == null) {
            return new CustomerlySplit(scope, resourceIndex + 1, 0L, null, null, 0, requests);
        }
        String minimum =
                page.ids.isEmpty() ? previousPageLastId : page.ids.get(page.ids.size() - 1);
        return new CustomerlySplit(scope, resourceIndex, page.next, minimum, null, 0, requests);
    }

    void validate(CustomerlySourceOptions options) {
        if (!options.scope.equals(scope)
                || resourceIndex < 0
                || resourceIndex > options.resources.size()
                || cursor < 0L
                || requests < 0
                || requests > options.maxRequests
                || detailIndex < 0
                || detailIndex > options.pageSize
                || (pageFingerprint == null && detailIndex != 0)
                || (pageFingerprint != null && !pageFingerprint.matches("[0-9a-f]{64}"))
                || (cursor == 0L && previousPageLastId != null)
                || (previousPageLastId != null && !previousPageLastId.matches("[1-9][0-9]{0,255}"))
                || (terminal(options) && (cursor != 0L || pageFingerprint != null))) {
            throw CustomerlySourceOptions.invalid(
                    "checkpoint", "invalid or changed Customerly read scope");
        }
    }
}
