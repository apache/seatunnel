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

import org.apache.seatunnel.shade.com.fasterxml.jackson.databind.JsonNode;
import org.apache.seatunnel.shade.com.fasterxml.jackson.databind.node.ArrayNode;
import org.apache.seatunnel.shade.com.fasterxml.jackson.databind.node.ObjectNode;

import org.apache.seatunnel.api.table.type.SeaTunnelRow;

import java.time.Instant;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Set;

/**
 * Validates an entire EasyPost listing before exposing rows or advancing a cursor.
 *
 * <p>Pagination uses the last raw record even when the local time range excludes the entire page.
 */
final class EasyPostPage {
    static final int MAX_ROWS = 50000;

    final List<SeaTunnelRow> rows;
    final String fingerprint;
    final EasyPostSplit next;

    private EasyPostPage(List<SeaTunnelRow> rows, String fingerprint, EasyPostSplit next) {
        this.rows = rows;
        this.fingerprint = fingerprint;
        this.next = next;
    }

    static EasyPostPage read(
            EasyPostTransport client,
            EasyPostSourceOptions config,
            EasyPostSplit split,
            String tableId,
            long deadline)
            throws EasyPostReadException, InterruptedException {
        EasyPostResource resource = split.resource(config);
        JsonNode root = EasyPostJson.root(client.get(resource, split.cursor, deadline));
        boolean more = hasMore(root, resource);
        JsonNode items = items(root, resource, config.includeSensitive);
        int limit = resource.cursorParameter == null ? MAX_ROWS : config.pageSize;
        if (!items.isArray() || items.size() > limit || (more && items.isEmpty())) {
            throw resource.failure("invalid native record list, page size or empty continuation");
        }
        ObjectNode effective = EasyPostJson.object().put("has_more", more);
        ArrayNode normalized = effective.putArray("items");
        List<SeaTunnelRow> rows = new ArrayList<>();
        Set<String> identities = new HashSet<>(split.priorPage);
        List<String> pageKeys = new ArrayList<>();
        String last = null;
        for (JsonNode item : items) {
            last = resource.recordId(item);
            String id = EasyPostSourceOptions.digest(last);
            if (!identities.add(id)) {
                throw resource.failure("duplicate native record identifier or overlapping page");
            }
            pageKeys.add(id);
            Instant time = resource.time(item);
            JsonNode payload =
                    resource == EasyPostResource.API_KEYS
                            ? item
                            : EasyPostAdmin.project(resource, item);
            if (config.includeSensitive) {
                payload = item;
            }
            normalized.add(payload);
            if (time == null || (!time.isBefore(config.start) && !time.isAfter(split.through))) {
                SeaTunnelRow row =
                        new SeaTunnelRow(
                                new Object[] {
                                    resource.resource,
                                    last,
                                    time == null ? null : time.toString(),
                                    EasyPostJson.record(payload)
                                });
                row.setTableId(tableId);
                rows.add(row);
            }
        }
        String digest = EasyPostJson.fingerprint(effective);
        if (split.fingerprint != null && !split.fingerprint.equals(digest)) {
            throw resource.failure("saved EasyPost page changed before replay");
        }
        if (System.nanoTime() - deadline >= 0L) {
            throw resource.failure("request deadline exceeded during list validation");
        }
        EasyPostSplit next = more ? split.nextPage(last, pageKeys) : split.advance();
        return new EasyPostPage(rows, digest, next);
    }

    private static boolean hasMore(JsonNode root, EasyPostResource resource)
            throws EasyPostReadException {
        if (root.has("error")) {
            throw resource.failure("provider returned an error instead of a listing");
        }
        JsonNode flag = root.path("has_more");
        if (resource.cursorParameter == null) {
            if (!flag.isMissingNode() && (!flag.isBoolean() || flag.booleanValue())) {
                throw resource.failure("unexpected continuation on an unpaginated resource");
            }
            return false;
        }
        if (!flag.isBoolean()) {
            throw resource.failure("missing or invalid has_more");
        }
        return flag.booleanValue();
    }

    private static JsonNode items(
            JsonNode root, EasyPostResource resource, boolean includeSensitive)
            throws EasyPostReadException {
        if (resource == EasyPostResource.API_KEYS) {
            ArrayNode owners = EasyPostAdmin.owners(root);
            return includeSensitive ? EasyPostJson.array().add(root) : owners;
        }
        return resource.envelope == null ? root : root.path(resource.envelope);
    }
}
