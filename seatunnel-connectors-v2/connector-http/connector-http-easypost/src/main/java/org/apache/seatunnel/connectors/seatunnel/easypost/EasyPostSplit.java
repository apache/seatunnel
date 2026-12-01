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
package org.apache.seatunnel.connectors.seatunnel.easypost;

import org.apache.seatunnel.api.source.SourceSplit;

import java.time.Instant;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.regex.Pattern;

/**
 * Immutable position of the sole ordered EasyPost scan.
 *
 * <p>The current cursor, recent digests and frozen time bounds are carried without provider
 * response bodies. An emitted prefix resumes only against the same effective page.
 */
final class EasyPostSplit implements SourceSplit {
    private static final long serialVersionUID = 1L;
    private static final int CURSOR_HISTORY = 64;
    private static final Pattern DIGEST = Pattern.compile("[0-9a-f]{64}");

    final String scope;
    final Instant through;
    final int viewIndex;
    final int requests;
    final String cursor;
    final List<String> priorPage;
    final List<String> recentCursors;
    final int published;
    final String fingerprint;

    private EasyPostSplit(
            String scope,
            Instant through,
            int viewIndex,
            int requests,
            String cursor,
            List<String> priorPage,
            List<String> recentCursors,
            int published,
            String fingerprint) {
        this.scope = scope;
        this.through = through;
        this.viewIndex = viewIndex;
        this.requests = requests;
        this.cursor = cursor;
        this.priorPage = priorPage;
        this.recentCursors = recentCursors;
        this.published = published;
        this.fingerprint = fingerprint;
    }

    static EasyPostSplit first(EasyPostSourceOptions config) {
        Instant through = config.end == null && config.start != null ? Instant.now() : config.end;
        if (config.start != null && through.isBefore(config.start)) {
            throw EasyPostSourceOptions.invalid(
                    "start_date", "must be at or before the scan start");
        }
        return new EasyPostSplit(config.scope, through, 0, 0, null, List.of(), List.of(), 0, null);
    }

    @Override
    public String splitId() {
        return "easypost-resource-scan";
    }

    boolean terminal(EasyPostSourceOptions config) {
        return viewIndex == config.views.size();
    }

    EasyPostResource resource(EasyPostSourceOptions config) {
        return config.views.get(viewIndex);
    }

    EasyPostSplit partial(String digest, int offset) {
        return new EasyPostSplit(
                scope,
                through,
                viewIndex,
                requests,
                cursor,
                priorPage,
                recentCursors,
                offset,
                digest);
    }

    EasyPostSplit advance() {
        return new EasyPostSplit(
                scope, through, viewIndex + 1, requests + 1, null, List.of(), List.of(), 0, null);
    }

    EasyPostSplit nextPage(String next, List<String> keys) throws EasyPostReadException {
        String digest = EasyPostSourceOptions.digest(next);
        if (recentCursors.contains(digest)) {
            throw new EasyPostReadException("pagination cursor repeated");
        }
        List<String> history = new ArrayList<>(recentCursors);
        if (history.size() == CURSOR_HISTORY) {
            history.remove(0);
        }
        history.add(digest);
        return new EasyPostSplit(
                scope,
                through,
                viewIndex,
                requests + 1,
                next,
                List.copyOf(keys),
                List.copyOf(history),
                0,
                null);
    }

    /**
     * Validates scope and bounded state before allowing replay to open a network connection.
     *
     * <p>A restored cursor must match the last identity of its preceding native page.
     */
    void validate(EasyPostSourceOptions config) {
        if (!config.scope.equals(scope)) {
            throw EasyPostSourceOptions.invalid("checkpoint", "read scope changed");
        }
        if ((through == null) != (config.start == null)
                || (config.start != null && through.isBefore(config.start))
                || (config.end != null && !config.end.equals(through))
                || viewIndex < 0
                || viewIndex > config.views.size()
                || requests < viewIndex
                || requests > config.maxRequests
                || published < 0
                || (published == 0 ? fingerprint != null : !digest(fingerprint))
                || !validDigests(priorPage, config.pageSize)
                || !validDigests(recentCursors, CURSOR_HISTORY)) {
            throw EasyPostSourceOptions.invalid("checkpoint", "invalid saved EasyPost position");
        }
        if (cursor == null && (!priorPage.isEmpty() || !recentCursors.isEmpty())) {
            throw EasyPostSourceOptions.invalid("checkpoint", "unexpected cursor history");
        }
        if (terminal(config)) {
            if (cursor != null || published != 0) {
                throw EasyPostSourceOptions.invalid("checkpoint", "invalid terminal position");
            }
            return;
        }
        EasyPostResource resource = resource(config);
        boolean paged = resource.cursorParameter != null;
        if (published >= (paged ? config.pageSize : EasyPostPage.MAX_ROWS)
                || (cursor != null
                        && (!paged
                                || !EasyPostResource.validId(cursor, resource.idPrefix)
                                || priorPage.isEmpty()
                                || recentCursors.isEmpty()
                                || !EasyPostSourceOptions.digest(cursor)
                                        .equals(priorPage.get(priorPage.size() - 1))
                                || !priorPage
                                        .get(priorPage.size() - 1)
                                        .equals(recentCursors.get(recentCursors.size() - 1))))) {
            throw EasyPostSourceOptions.invalid("checkpoint", "invalid saved resource position");
        }
    }

    private static boolean validDigests(List<String> values, int max) {
        return values != null
                && values.size() <= max
                && values.stream().allMatch(EasyPostSplit::digest)
                && new HashSet<>(values).size() == values.size();
    }

    private static boolean digest(String value) {
        return value != null && DIGEST.matcher(value).matches();
    }
}
