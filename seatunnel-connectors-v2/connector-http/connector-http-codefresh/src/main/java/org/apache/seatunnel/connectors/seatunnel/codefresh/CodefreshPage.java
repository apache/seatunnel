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
package org.apache.seatunnel.connectors.seatunnel.codefresh;

import org.apache.seatunnel.shade.com.fasterxml.jackson.databind.JsonNode;

import org.apache.seatunnel.api.table.type.SeaTunnelRow;

import okhttp3.HttpUrl;

import java.util.ArrayList;
import java.util.Collections;
import java.util.HashSet;
import java.util.Iterator;
import java.util.List;
import java.util.Set;

/**
 * Interprets Codefresh response envelopes and computes a verified next position.
 *
 * <p>Shape, pagination and identity checks finish before any part of the response is published.
 */
final class CodefreshPage {
    static final int MAX_ROWS = 5000;
    static final int MAX_REPORTS = 512;

    final List<SeaTunnelRow> rows;
    final CodefreshSplit next;
    final String fingerprint;

    private CodefreshPage(List<SeaTunnelRow> rows, CodefreshSplit next, String fingerprint) {
        this.rows = rows;
        this.next = next;
        this.fingerprint = fingerprint;
    }

    /**
     * Reads one provider response or replays one committed build page without emitting rows.
     *
     * <p>The supplied replay coordinate always follows the previous verified page in this session.
     */
    static CodefreshPage read(
            CodefreshTransport client,
            CodefreshConfig config,
            CodefreshSplit state,
            String tableId,
            long expires,
            String buildSession,
            int replayPage)
            throws CodefreshReadException, InterruptedException {
        CodefreshResource resource = config.resources.get(state.resourceIndex);
        int coordinate = replayPage == 0 ? state.coordinate : replayPage;
        HttpUrl target = target(client, config, state, resource, coordinate);
        JsonNode root =
                CodefreshJson.root(
                        client.get(
                                resource,
                                target,
                                resource == CodefreshResource.BUILDS ? buildSession : null,
                                expires),
                        resource);
        String digest = CodefreshJson.fingerprint(root, resource);
        if (resource == CodefreshResource.BUILDS) {
            validateBuild(root, coordinate, buildSession, resource);
        }
        if (replayPage > 0) {
            if (!digest.equals(state.buildPages.get(replayPage - 1))) {
                throw resource.failure("committed build page changed during session recovery");
            }
            CodefreshTransport.checkDeadline(resource, expires);
            return new CodefreshPage(List.of(), state, digest);
        }
        if (state.fingerprint != null && !state.fingerprint.equals(digest)) {
            throw resource.failure(
                    "checkpoint page changed before its remaining rows could be read");
        }
        if (resource == CodefreshResource.ANALYTICS_REPORTS && state.reportNames.isEmpty()) {
            List<JsonNode> metadata = reports(root, resource);
            List<String> names = discover(config, metadata, resource);
            CodefreshTransport.checkDeadline(resource, expires);
            return new CodefreshPage(List.of(), state.afterDiscovery(config, names), digest);
        }
        List<JsonNode> records = records(resource, root);
        boolean paginated = orderedPage(resource);
        if (paginated && records.size() > config.pageSize) {
            throw resource.failure("provider returned more rows than the requested page size");
        }

        List<SeaTunnelRow> output = new ArrayList<>(records.size());
        Set<String> ids = paginated ? new HashSet<>() : Set.of();
        String parent = parent(config, state, resource);
        for (JsonNode record : records) {
            if (!record.isObject()) {
                throw resource.failure("expected a JSON record object");
            }
            String id = resource.id(record);
            if (paginated) {
                String occurrence = occurrence(resource, record, id);
                if (!ids.add(occurrence) || state.previousIds.contains(occurrence)) {
                    throw resource.failure(
                            "record identity repeated within or across adjacent pages");
                }
            }
            if (resource == CodefreshResource.ANALYTICS_REPORTS) {
                JsonNode name = record.path("reportName");
                if (!name.isMissingNode()
                        && !name.isNull()
                        && (!name.isTextual() || !parent.equals(name.textValue()))) {
                    throw resource.failure(
                            "report response did not belong to the requested report");
                }
            }
            SeaTunnelRow row =
                    new SeaTunnelRow(
                            new Object[] {
                                resource.tag,
                                id,
                                parent,
                                resource.time(record),
                                CodefreshJson.record(record, resource)
                            });
            row.setTableId(tableId);
            output.add(row);
        }
        CodefreshSplit next = next(config, state, resource, digest, root, output.size(), ids);
        CodefreshTransport.checkDeadline(resource, expires);
        return new CodefreshPage(output, next, digest);
    }

    private static HttpUrl target(
            CodefreshTransport client,
            CodefreshConfig config,
            CodefreshSplit state,
            CodefreshResource resource,
            int coordinate) {
        HttpUrl.Builder target = client.target();
        if (resource == CodefreshResource.ACCOUNTS) {
            return target.addPathSegment("accounts")
                    .addPathSegment(config.account)
                    .addPathSegment("users")
                    .build();
        }
        if (resource == CodefreshResource.ANALYTICS_REPORTS && state.reportNames.isEmpty()) {
            return target.addPathSegments(CodefreshResource.ANALYTICS_METADATA.path).build();
        }
        target.addPathSegments(resource.path);
        switch (resource) {
            case BUILDS:
                target.addQueryParameter("page", Integer.toString(coordinate))
                        .addQueryParameter("limit", Integer.toString(config.pageSize))
                        .addQueryParameter("startDate", config.start.toString())
                        .addQueryParameter("endDate", state.dateEnd.toString());
                break;
            case AUDIT:
                target.addQueryParameter("page", Integer.toString(coordinate))
                        .addQueryParameter("pageSize", Integer.toString(config.pageSize))
                        .addQueryParameter("from", Long.toString(config.start.toEpochMilli()))
                        .addQueryParameter("to", Long.toString(state.dateEnd.toEpochMilli()));
                break;
            case PROJECTS:
            case PIPELINES:
            case STEP_TYPES:
                target.addQueryParameter("offset", Integer.toString(coordinate))
                        .addQueryParameter("limit", Integer.toString(config.pageSize));
                break;
            case ANALYTICS_REPORTS:
                target.addPathSegment(state.reportNames.get(state.reportIndex));
                for (String date : config.reportDates) {
                    target.addQueryParameter("dateRange", date);
                }
                if (config.granularity != null) {
                    target.addQueryParameter("granularity", config.granularity);
                }
                break;
            default:
                break;
        }
        return target.build();
    }

    private static void validateBuild(
            JsonNode root, int page, String session, CodefreshResource resource)
            throws CodefreshReadException {
        JsonNode pagination = root.path("pagination");
        JsonNode echo = pagination.path("sessionId");
        JsonNode returnedPage = pagination.path("page");
        if (!echo.isTextual()
                || !session.equals(echo.textValue())
                || !returnedPage.isIntegralNumber()
                || !returnedPage.canConvertToInt()
                || returnedPage.intValue() != page
                || !pagination.path("nextPage").isBoolean()) {
            throw resource.failure("invalid build pagination session, page or nextPage");
        }
    }

    private static List<JsonNode> records(CodefreshResource resource, JsonNode root)
            throws CodefreshReadException {
        switch (resource) {
            case ACCOUNTS:
                return root.isObject() && root.hasNonNull("_id")
                        ? List.of(root)
                        : array(root, resource);
            case ACCOUNT_SETTINGS:
                return singleton(root, resource);
            case EXECUTION_CONTEXTS:
                return array(root.isArray() ? root : root.path("docs"), resource);
            case AGENTS:
            case CONTEXTS:
            case HELM_REPOS:
                return array(root, resource);
            case BUILDS:
                return array(root.path("workflows").path("docs"), resource);
            case AUDIT:
                return array(root.path("data"), resource);
            case ANALYTICS_METADATA:
                return reports(root, resource);
            case ANALYTICS_REPORTS:
                return root.path("data").isArray()
                        ? array(root.path("data"), resource)
                        : singleton(root, resource);
            case PROJECTS:
                return array(root.isArray() ? root : root.path("projects"), resource);
            case PIPELINES:
                return array(root.path("docs"), resource);
            case STEP_TYPES:
                JsonNode docs = root.path("docs");
                return docs.isObject()
                        ? dictionary(docs, MAX_ROWS, resource)
                        : array(docs, resource);
            default:
                throw resource.failure("unsupported provider response shape");
        }
    }

    private static List<JsonNode> reports(JsonNode root, CodefreshResource resource)
            throws CodefreshReadException {
        return dictionary(root.path("reports"), MAX_REPORTS, resource);
    }

    private static List<JsonNode> dictionary(JsonNode node, int maximum, CodefreshResource resource)
            throws CodefreshReadException {
        if (!node.isObject() || node.size() > maximum) {
            throw resource.failure("invalid or oversized response dictionary");
        }
        List<String> keys = new ArrayList<>(node.size());
        for (Iterator<String> fields = node.fieldNames(); fields.hasNext(); ) {
            keys.add(fields.next());
        }
        Collections.sort(keys);
        List<JsonNode> values = new ArrayList<>(keys.size());
        for (String key : keys) {
            JsonNode item = node.get(key);
            if (!item.isObject()) {
                throw resource.failure("response dictionary contains a non-object entry");
            }
            values.add(item);
        }
        return values;
    }

    private static List<JsonNode> singleton(JsonNode value, CodefreshResource resource)
            throws CodefreshReadException {
        if (!value.isObject() || value.hasNonNull("error")) {
            throw resource.failure("expected a JSON result object");
        }
        return List.of(value);
    }

    private static List<JsonNode> array(JsonNode value, CodefreshResource resource)
            throws CodefreshReadException {
        if (!value.isArray() || value.size() > MAX_ROWS) {
            throw resource.failure("invalid or oversized response array");
        }
        List<JsonNode> records = new ArrayList<>(value.size());
        value.forEach(records::add);
        return records;
    }

    private static List<String> discover(
            CodefreshConfig config, List<JsonNode> metadata, CodefreshResource resource)
            throws CodefreshReadException {
        List<String> names = new ArrayList<>();
        Set<String> known = new HashSet<>();
        for (JsonNode report : metadata) {
            JsonNode name = report.path("reportName");
            if (!name.isTextual()
                    || !CodefreshConfig.segment(name.textValue())
                    || !known.add(name.textValue())) {
                throw resource.failure("invalid or duplicate report name in analytics metadata");
            }
            names.add(name.textValue());
        }
        if (config.reportNames.isEmpty()) {
            return names;
        }
        if (!known.containsAll(config.reportNames)) {
            throw resource.failure("configured report name is not discoverable");
        }
        return config.reportNames;
    }

    private static String parent(
            CodefreshConfig config, CodefreshSplit state, CodefreshResource resource) {
        if (resource == CodefreshResource.ACCOUNTS) {
            return config.account;
        }
        return resource == CodefreshResource.ANALYTICS_REPORTS
                ? state.reportNames.get(state.reportIndex)
                : null;
    }

    private static boolean orderedPage(CodefreshResource resource) {
        return resource == CodefreshResource.BUILDS
                || resource == CodefreshResource.AUDIT
                || resource == CodefreshResource.PROJECTS
                || resource == CodefreshResource.PIPELINES
                || resource == CodefreshResource.STEP_TYPES;
    }

    private static String occurrence(CodefreshResource resource, JsonNode record, String id)
            throws CodefreshReadException {
        // Different versions of the same step type retain the same public name.
        if (resource == CodefreshResource.STEP_TYPES) {
            JsonNode version = record.path("metadata").path("version");
            if (!version.isMissingNode() && !version.isNull()) {
                return CodefreshConfig.digest(id + '\n' + CodefreshJson.record(version, resource));
            }
        }
        return CodefreshConfig.digest(id);
    }

    private static CodefreshSplit next(
            CodefreshConfig config,
            CodefreshSplit state,
            CodefreshResource resource,
            String digest,
            JsonNode root,
            int rows,
            Set<String> ids)
            throws CodefreshReadException {
        switch (resource) {
            case BUILDS:
                if (!root.path("pagination").path("nextPage").booleanValue()) {
                    return state.nextResource(config);
                }
                if (state.buildPages.size() == CodefreshSplit.MAX_BUILD_HISTORY) {
                    throw resource.failure(
                            "build recovery history exhausted; reduce the date window");
                }
                return state.nextBuild(digest, ids);
            case AUDIT:
                return rows > 0
                        ? state.nextPage(state.coordinate + 1, ids)
                        : state.nextResource(config);
            case PROJECTS:
            case PIPELINES:
            case STEP_TYPES:
                // These endpoints document offsets, but do not promise that a short page is final.
                return rows > 0
                        ? state.nextPage(state.coordinate + rows, ids)
                        : state.nextResource(config);
            case ANALYTICS_REPORTS:
                return state.afterReport(config);
            default:
                return state.nextResource(config);
        }
    }
}
