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
package org.apache.seatunnel.connectors.seatunnel.concord;

import org.apache.seatunnel.shade.com.fasterxml.jackson.databind.JsonNode;

import org.apache.seatunnel.api.table.type.SeaTunnelRow;

import okhttp3.HttpUrl;

import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Deque;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;

/**
 * Reads and validates Concord organizations, inventory and page coordinates.
 *
 * <p>The bound organization is request provenance. Agreement owner organization data remains in the
 * original payload because a shared document can be owned by another organization.
 */
final class ConcordPage {
    final List<SeaTunnelRow> rows;
    final ConcordSplit next;
    final String fingerprint;

    private ConcordPage(List<SeaTunnelRow> rows, ConcordSplit next, String fingerprint) {
        this.rows = rows;
        this.next = next;
        this.fingerprint = fingerprint;
    }

    /**
     * Reads one resource or revalidates the worklist of an assigned child position.
     *
     * <p>Organization revalidation emits no rows and does not take over the saved child page.
     */
    static ConcordPage read(
            ConcordTransport client,
            ConcordConfig config,
            ConcordSplit state,
            String tableId,
            long deadline,
            boolean verifyOrganizations)
            throws ConcordReadException, InterruptedException {
        ConcordResource resource =
                verifyOrganizations ? ConcordResource.USER_ORGANIZATIONS : state.resource(config);
        HttpUrl url = target(client, config, state, resource);
        JsonNode root = ConcordJson.root(client.get(resource, url, deadline), resource);
        if (root.hasNonNull("error")
                || (resource == ConcordResource.AGREEMENTS
                        && root.hasNonNull("result")
                        && !"success".equals(root.path("result").textValue()))) {
            throw resource.failure("provider reported an unsuccessful JSON response");
        }
        if (verifyOrganizations) {
            List<String> ids = organizations(root, config, resource, null, tableId);
            if (!state.organizations.equals(ids)) {
                throw resource.failure("visible organization worklist changed since checkpoint");
            }
            ConcordTransport.checkDeadline(resource, deadline);
            return new ConcordPage(List.of(), state, null);
        }
        String fingerprint = ConcordJson.fingerprint(root, resource);
        if (state.fingerprint != null && !state.fingerprint.equals(fingerprint)) {
            throw resource.failure(
                    "checkpoint page changed before its remaining rows could be read");
        }
        ConcordPage page;
        if (resource == ConcordResource.USER_ORGANIZATIONS) {
            List<SeaTunnelRow> output = new ArrayList<>();
            List<String> ids =
                    organizations(
                            root,
                            config,
                            resource,
                            config.emitOrganizations ? output : null,
                            tableId);
            page = new ConcordPage(output, state.discovered(config, ids), fingerprint);
        } else {
            page = data(root, config, state, resource, tableId, fingerprint);
        }
        ConcordTransport.checkDeadline(resource, deadline);
        return page;
    }

    private static List<String> organizations(
            JsonNode root,
            ConcordConfig config,
            ConcordResource resource,
            List<SeaTunnelRow> output,
            String tableId)
            throws ConcordReadException {
        JsonNode records =
                array(
                        root.path("organizations"),
                        ConcordSplit.MAX_ORGANIZATIONS,
                        resource,
                        "organizations");
        Map<String, JsonNode> visible = new HashMap<>();
        for (JsonNode item : records) {
            String id = positiveInt64(item.path("id"), resource, "organization ID");
            if (!item.isObject() || visible.putIfAbsent(id, item) != null) {
                throw resource.failure("organization ID repeated in discovery");
            }
        }
        if (!visible.keySet().containsAll(config.organizationIds)) {
            throw resource.failure("configured organization is not visible to this API key");
        }
        List<String> selected =
                config.organizationIds.isEmpty()
                        ? ConcordConfig.sortedOrganizations(visible.keySet())
                        : config.organizationIds;
        if (output != null) {
            for (String id : selected) {
                output.add(row(config, resource, id, id, visible.get(id), tableId));
            }
        }
        return selected;
    }

    private static HttpUrl target(
            ConcordTransport client,
            ConcordConfig config,
            ConcordSplit state,
            ConcordResource resource) {
        HttpUrl.Builder url = client.target();
        if (resource == ConcordResource.USER_ORGANIZATIONS) {
            return url.addPathSegments("user/me/organizations").build();
        }
        String org = state.organization();
        int limit = state.effectiveLimit == 0 ? config.pageSize : state.effectiveLimit;
        if (resource == ConcordResource.AGREEMENTS) {
            url.addPathSegments("user/me/organizations")
                    .addPathSegment(org)
                    .addPathSegment("agreements")
                    .addQueryParameter("isInboxed", Boolean.toString(!config.archived));
            for (String status : config.statuses) {
                url.addQueryParameter("statuses", status);
            }
            return numbered(url, state.coordinate, limit);
        }
        if (resource == ConcordResource.TAGS) {
            return url.addPathSegment("tags").addQueryParameter("organizationId", org).build();
        }
        url.addPathSegment("organizations").addPathSegment(org);
        switch (resource) {
            case ORGANIZATION:
                return url.build();
            case FOLDERS:
                return url.addPathSegment("folders").build();
            case REPORTS:
                return numbered(url.addPathSegment("reports"), state.coordinate, limit);
            case MEMBERS:
                return url.addPathSegment("members")
                        .addQueryParameter("start", Integer.toString(state.coordinate))
                        .addQueryParameter("limit", Integer.toString(limit))
                        .addQueryParameter("corporation", "false")
                        .addQueryParameter("invitations", Boolean.toString(config.invitations))
                        .addQueryParameter("includeInactive", Boolean.toString(config.inactive))
                        .build();
            default:
                throw new IllegalStateException("Unexpected Concord child resource");
        }
    }

    private static HttpUrl numbered(HttpUrl.Builder url, int page, int limit) {
        return url.addQueryParameter("page", Integer.toString(page))
                .addQueryParameter("numberOfItemsByPage", Integer.toString(limit))
                .build();
    }

    private static ConcordPage data(
            JsonNode root,
            ConcordConfig config,
            ConcordSplit state,
            ConcordResource resource,
            String tableId,
            String fingerprint)
            throws ConcordReadException {
        String organization = state.organization();
        List<SeaTunnelRow> rows = new ArrayList<>();
        Set<String> ids = new HashSet<>();
        if (resource.records == null) {
            rows.add(
                    row(
                            config,
                            resource,
                            identity(config, resource, root, organization),
                            organization,
                            root,
                            tableId));
        } else {
            int cap =
                    resource.mode == ConcordResource.Mode.UNPAGED
                            ? ConcordSplit.MAX_ROWS
                            : config.pageSize;
            for (JsonNode object :
                    array(root.path(resource.records), cap, resource, resource.records)) {
                String id = identity(config, resource, object, organization);
                String digest = ConcordConfig.digest(id);
                if (!ids.add(digest) || state.previousIds.contains(digest)) {
                    throw resource.failure(
                            "record identity repeated within or across adjacent pages");
                }
                rows.add(row(config, resource, id, organization, object, tableId));
            }
        }
        ConcordSplit next =
                resource.mode == ConcordResource.Mode.UNPAGED
                        ? state.afterResource(config)
                        : continuePage(root, config, state, resource, rows.size(), ids);
        return new ConcordPage(rows, next, fingerprint);
    }

    private static ConcordSplit continuePage(
            JsonNode root,
            ConcordConfig config,
            ConcordSplit state,
            ConcordResource resource,
            int rows,
            Set<String> ids)
            throws ConcordReadException {
        int requested = state.effectiveLimit == 0 ? config.pageSize : state.effectiveLimit;
        long total =
                nonnegative(
                        root.path(resource == ConcordResource.AGREEMENTS ? "total" : "totalCount"),
                        resource,
                        "total result count");
        int effective = requested;
        if (resource == ConcordResource.AGREEMENTS) {
            effective = effectiveLimit(root.path("numberOfItemsByPage"), requested, resource);
            if (nonnegative(root.path("page"), resource, "page") != state.coordinate
                    || nonnegative(root.path("numberOfItems"), resource, "numberOfItems") != rows) {
                throw resource.failure(
                        "native agreement page metadata does not match the requested page");
            }
            // This additional count describes invitations. The documented total already covers
            // the documents and invitations matching the query, so do not add it again.
            nonnegative(root.path("totalInvitations"), resource, "totalInvitations");
        } else if (resource == ConcordResource.MEMBERS) {
            effective = effectiveLimit(root.path("limit"), requested, resource);
            if (nonnegative(root.path("start"), resource, "start") != state.coordinate) {
                throw resource.failure("native member offset does not match the requested offset");
            }
        }
        long base =
                resource.mode == ConcordResource.Mode.PAGE
                        ? (long) effective * state.coordinate
                        : state.coordinate;
        long end = base + rows;
        if ((state.total != -1 && state.total != total)
                || (state.effectiveLimit != 0 && state.effectiveLimit != effective)
                || rows > effective
                || end > total
                || (rows == 0 && end != total)) {
            throw resource.failure("inconsistent total or pagination metadata");
        }
        if (end == total) {
            return state.afterResource(config);
        }
        if (resource.mode == ConcordResource.Mode.PAGE && rows < effective) {
            throw resource.failure("short numbered page before the reported total");
        }
        int coordinate =
                resource.mode == ConcordResource.Mode.PAGE
                        ? state.coordinate + 1
                        : state.coordinate + rows;
        return state.nextPage(coordinate, effective, total, ids);
    }

    private static int effectiveLimit(JsonNode value, int requested, ConcordResource resource)
            throws ConcordReadException {
        long limit = nonnegative(value, resource, "page limit");
        if (limit < 1 || limit > requested) {
            throw resource.failure("provider page limit exceeds the request or is zero");
        }
        return (int) limit;
    }

    private static String identity(
            ConcordConfig config, ConcordResource resource, JsonNode value, String organization)
            throws ConcordReadException {
        if (!value.isObject()) {
            throw resource.failure("expected a JSON record object");
        }
        switch (resource) {
            case AGREEMENTS:
                String uid = text(value.path("uuid"), 22, resource, "agreement UUID");
                if (uid.length() != 6 && uid.length() != 22) {
                    throw resource.failure("invalid agreement UUID length");
                }
                if (!config.archived && !value.path("isInboxed").booleanValue()) {
                    throw resource.failure("agreement was outside the selected inbox scope");
                }
                if (!config.statuses.isEmpty()
                        && !config.statuses.contains(value.path("status").asText())) {
                    throw resource.failure("agreement was outside the selected stages");
                }
                return uid;
            case ORGANIZATION:
                String id = positiveInt64(value.path("id"), resource, "organization ID");
                if (!organization.equals(id)) {
                    throw resource.failure("organization detail did not match its request");
                }
                return id;
            case FOLDERS:
                return folderTree(value, resource);
            case REPORTS:
                return text(value.path("id"), 4096, resource, "report ID");
            case TAGS:
                if (!organization.equals(
                        positiveInt64(
                                value.path("organizationId"), resource, "tag organization ID"))) {
                    throw resource.failure("tag did not belong to its requested organization");
                }
                return positiveInt64(value.path("id"), resource, "tag ID");
            case MEMBERS:
                return member(config, value, organization, resource);
            default:
                throw resource.failure("unsupported response identity");
        }
    }

    private static String member(
            ConcordConfig config, JsonNode value, String organization, ConcordResource resource)
            throws ConcordReadException {
        JsonNode bound = value.path("organization").path("id");
        if (!bound.isMissingNode()
                && !bound.isNull()
                && !organization.equals(positiveInt64(bound, resource, "member organization ID"))) {
            throw resource.failure("member did not belong to its requested organization");
        }
        JsonNode typeValue = value.path("type");
        String type;
        if (typeValue.isMissingNode() || typeValue.isNull()) {
            boolean user = value.path("user").isObject() || value.hasNonNull("userOrganizationId");
            boolean invitation = value.path("invitation").isObject();
            if (user == invitation) {
                throw resource.failure("missing unambiguous member type");
            }
            type = user ? "USER" : "INVITATION";
        } else {
            type = text(typeValue, 16, resource, "member type");
        }
        if ("INVITATION".equals(type) && config.invitations) {
            return "invitation:"
                    + positiveInt64(value.path("invitation").path("id"), resource, "invitation ID");
        }
        if (!"USER".equals(type)
                || (!config.inactive
                        && value.path("isActive").isBoolean()
                        && !value.path("isActive").booleanValue())) {
            throw resource.failure("member was outside the selected membership scope");
        }
        JsonNode membership = value.path("userOrganizationId");
        if (membership.isMissingNode() || membership.isNull()) {
            return "user:" + positiveInt64(value.path("user").path("id"), resource, "user ID");
        }
        return positiveInt64(membership, resource, "membership ID");
    }

    private static String folderTree(JsonNode root, ConcordResource resource)
            throws ConcordReadException {
        String rootId = Long.toString(nonnegative(root.path("id"), resource, "folder root ID"));
        Deque<JsonNode> pending = new ArrayDeque<>();
        Set<Long> seen = new HashSet<>();
        pending.add(root);
        while (!pending.isEmpty()) {
            JsonNode node = pending.remove();
            if (!node.isObject()
                    || !seen.add(nonnegative(node.path("id"), resource, "folder ID"))
                    || seen.size() > ConcordSplit.MAX_ROWS) {
                throw resource.failure("invalid, repeated or oversized folder tree");
            }
            if (!node.path("name").isTextual()) {
                throw resource.failure("invalid folder name");
            }
            JsonNode children =
                    array(node.path("children"), ConcordSplit.MAX_ROWS, resource, "children");
            if ((long) pending.size() + seen.size() + children.size() > ConcordSplit.MAX_ROWS) {
                throw resource.failure("folder tree exceeds the node limit");
            }
            children.forEach(pending::add);
        }
        return rootId;
    }

    private static SeaTunnelRow row(
            ConcordConfig config,
            ConcordResource resource,
            String id,
            String organization,
            JsonNode payload,
            String tableId)
            throws ConcordReadException {
        SeaTunnelRow row =
                new SeaTunnelRow(
                        new Object[] {
                            resource.tag,
                            id,
                            organization,
                            config.environment,
                            ConcordJson.record(payload, resource)
                        });
        row.setTableId(tableId);
        return row;
    }

    private static String positiveInt64(JsonNode node, ConcordResource resource, String field)
            throws ConcordReadException {
        long id = nonnegative(node, resource, field);
        if (id == 0L) {
            throw resource.failure("invalid " + field);
        }
        return Long.toString(id);
    }

    private static long nonnegative(JsonNode node, ConcordResource resource, String field)
            throws ConcordReadException {
        if (!node.isIntegralNumber() || !node.canConvertToLong() || node.longValue() < 0L) {
            throw resource.failure("invalid " + field);
        }
        return node.longValue();
    }

    private static String text(JsonNode node, int limit, ConcordResource resource, String field)
            throws ConcordReadException {
        if (!node.isTextual() || node.textValue().isBlank() || node.textValue().length() > limit) {
            throw resource.failure("invalid " + field);
        }
        return node.textValue();
    }

    private static JsonNode array(JsonNode node, int limit, ConcordResource resource, String field)
            throws ConcordReadException {
        if (!node.isArray() || node.size() > limit) {
            throw resource.failure("invalid or oversized " + field);
        }
        return node;
    }
}
