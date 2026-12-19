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
package org.apache.seatunnel.connectors.seatunnel.datascope;

import org.apache.seatunnel.api.source.SourceSplit;

import java.time.Instant;
import java.time.LocalDate;
import java.util.List;

/**
 * Immutable resource, window and page position committed alongside emitted rows.
 *
 * <p>The source remembers its end instant and provider page fingerprints across engine recovery.
 * Provider row payloads are not included in the checkpoint.
 */
final class DataScopeSplit implements SourceSplit {
    private static final long serialVersionUID = 1L;

    final String scope;
    final Instant scanEnd;
    final int resourceIndex;
    final LocalDate day;
    final long offset;
    final List<String> previousIds;
    final String fingerprint;
    final int published;
    final int requests;

    private DataScopeSplit(
            String scope,
            Instant scanEnd,
            int resourceIndex,
            LocalDate day,
            long offset,
            List<String> previousIds,
            String fingerprint,
            int published,
            int requests) {
        this.scope = scope;
        this.scanEnd = scanEnd;
        this.resourceIndex = resourceIndex;
        this.day = day;
        this.offset = offset;
        this.previousIds = previousIds;
        this.fingerprint = fingerprint;
        this.published = published;
        this.requests = requests;
    }

    static DataScopeSplit first(DataScopeConfig options) {
        LocalDate day = options.resources.get(0).dated ? options.start : null;
        return new DataScopeSplit(
                options.scope, options.scanEnd(), 0, day, 0L, List.of(), null, 0, 0);
    }

    @Override
    public String splitId() {
        return "datascope-records";
    }

    boolean terminal(DataScopeConfig options) {
        return resourceIndex == options.resources.size();
    }

    DataScopeResource resource(DataScopeConfig options) {
        return options.resources.get(resourceIndex);
    }

    DataScopeSplit partial(String pageFingerprint, int count) {
        return new DataScopeSplit(
                scope,
                scanEnd,
                resourceIndex,
                day,
                offset,
                previousIds,
                pageFingerprint,
                count,
                requests);
    }

    DataScopeSplit afterAnswerPage(int received, List<String> ids) {
        return new DataScopeSplit(
                scope,
                scanEnd,
                resourceIndex,
                day,
                Math.addExact(offset, received),
                List.copyOf(ids),
                null,
                0,
                requests + 1);
    }

    DataScopeSplit finish(DataScopeConfig options, LocalDate nextWindow) {
        if (nextWindow != null && options.midnight(nextWindow).isBefore(scanEnd)) {
            return new DataScopeSplit(
                    scope,
                    scanEnd,
                    resourceIndex,
                    nextWindow,
                    0L,
                    List.of(),
                    null,
                    0,
                    requests + 1);
        }
        int next = resourceIndex + 1;
        LocalDate firstDay =
                next < options.resources.size() && options.resources.get(next).dated
                        ? options.start
                        : null;
        return new DataScopeSplit(
                scope, scanEnd, next, firstDay, 0L, List.of(), null, 0, requests + 1);
    }

    void validate(DataScopeConfig options) {
        if (!options.scope.equals(scope)
                || scanEnd == null
                || resourceIndex < 0
                || resourceIndex > options.resources.size()
                || (options.end != null && !scanEnd.equals(options.midnight(options.end)))
                || offset < 0
                || offset > (long) options.maxRequests * options.pageSize
                || previousIds == null
                || (offset > 0) != !previousIds.isEmpty()
                || previousIds.size() > options.pageSize
                || previousIds.stream()
                        .anyMatch(id -> id == null || !id.matches("[1-9][0-9]{0,255}"))
                || published < 0
                || published > options.maxBytes
                || (published > 0) != (fingerprint != null)
                || (fingerprint != null && !fingerprint.matches("[0-9a-f]{64}"))
                || requests < 0
                || requests > options.maxRequests
                || (published > 0 && requests == options.maxRequests)
                || (terminal(options) && (offset != 0L || day != null || published != 0))) {
            throw DataScopeConfig.invalid("checkpoint", "invalid or changed DataScope read scope");
        }
        if (terminal(options)) {
            return;
        }
        DataScopeResource resource = resource(options);
        if ((day != null) != resource.dated
                || (day != null
                        && (day.isBefore(options.start)
                                || !options.midnight(day).isBefore(scanEnd)))
                || (offset != 0L && resource != DataScopeResource.ANSWERS)
                || (resource == DataScopeResource.ANSWERS && published > options.pageSize)) {
            throw DataScopeConfig.invalid(
                    "checkpoint", "invalid DataScope window or page position");
        }
    }
}
