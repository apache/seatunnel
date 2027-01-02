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
package org.apache.seatunnel.connectors.seatunnel.commcare;

import org.apache.seatunnel.shade.com.fasterxml.jackson.databind.JsonNode;

import org.apache.seatunnel.api.table.type.SeaTunnelRow;

import okhttp3.HttpUrl;

import java.net.URI;
import java.time.Instant;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.Iterator;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.regex.Pattern;

/**
 * Reads one CommCare API response and validates its native application and pagination fields.
 *
 * <p>Before publication, a full validated page determines both the next scan position and the form
 * IDs to add to the reader's case index.
 */
final class CommCarePage {
    private static final int MAX_MODULES = 512;
    private static final int MAX_DISCOVERED_FORMS = 4096;
    private static final int MAX_CASE_LINKS = 20000;
    private static final Pattern DECIMAL = Pattern.compile("0|[1-9][0-9]{0,8}");

    final List<SeaTunnelRow> rows;
    final CommCareSplit next;
    final Set<String> formIds;
    final String fingerprint;

    private CommCarePage(
            List<SeaTunnelRow> rows, CommCareSplit next, Set<String> formIds, String fingerprint) {
        this.rows = rows;
        this.next = next;
        this.formIds = formIds;
        this.fingerprint = fingerprint;
    }

    /**
     * Resolves one application, form or case page for the frozen scan.
     *
     * <p>A clipped or filtered row still participates in the raw response fingerprint. Replay of an
     * unpublished suffix cannot silently change which records the filtered prefix contained.
     */
    static CommCarePage read(
            CommCareTransport client,
            CommCareConfig config,
            CommCareSplit state,
            Set<String> knownFormIds,
            String tableId,
            long deadline)
            throws CommCareReadException, InterruptedException {
        CommCarePhase phase = state.phase;
        HttpUrl request = target(client, config, state);
        JsonNode root = CommCareJson.root(client.get(phase, request, deadline), phase);
        String fingerprint = CommCareJson.fingerprint(root, phase);
        if (state.fingerprint != null && !state.fingerprint.equals(fingerprint)) {
            throw phase.failure("checkpoint page changed before its remaining rows could be read");
        }
        CommCarePage page =
                phase == CommCarePhase.APPLICATION
                        ? new CommCarePage(
                                List.of(),
                                state.discovered(config, discover(root, config)),
                                Set.of(),
                                fingerprint)
                        : data(root, config, state, knownFormIds, request, tableId, fingerprint);
        CommCareTransport.checkDeadline(phase, deadline);
        return page;
    }

    private static HttpUrl target(
            CommCareTransport client, CommCareConfig config, CommCareSplit state) {
        HttpUrl.Builder target =
                client.target()
                        .addPathSegment("a")
                        .addPathSegment(config.project)
                        .addPathSegment("api");
        if (state.phase == CommCarePhase.APPLICATION) {
            return target.addPathSegments("application/v1")
                    .addPathSegment(config.application)
                    .addPathSegment("")
                    .addQueryParameter("format", "json")
                    .addQueryParameter("extras", "true")
                    .build();
        }
        boolean forms = state.phase == CommCarePhase.FORMS;
        target.addPathSegments(forms ? "form/v1/" : "case/v1/")
                .addQueryParameter("format", "json")
                .addQueryParameter("order_by", "indexed_on")
                .addQueryParameter("limit", Integer.toString(state.limit(config)))
                .addQueryParameter("offset", Integer.toString(state.offset))
                // The provider indexes dates at millisecond precision. Retrieve entire boundary
                // buckets and apply exact microsecond bounds after decoding to avoid splitting
                // ties.
                .addQueryParameter(
                        "indexed_on_start",
                        CommCareConfig.requestTime(
                                Instant.ofEpochMilli(state.windowStart.toEpochMilli())))
                .addQueryParameter(
                        "indexed_on_end",
                        CommCareConfig.requestTime(
                                Instant.ofEpochMilli(
                                        state.windowEnd.minusNanos(1000L).toEpochMilli())));
        if (forms) {
            target.addQueryParameter("app_id", config.application)
                    .addQueryParameter("xmlns", state.form().namespace);
        }
        return target.build();
    }

    private static List<CommCareForm> discover(JsonNode root, CommCareConfig config)
            throws CommCareReadException {
        CommCarePhase phase = CommCarePhase.APPLICATION;
        if (!config.application.equals(text(root.path("id"), 128, phase, "application ID"))) {
            throw phase.failure("application response does not match the requested ID");
        }
        JsonNode modules = array(root.path("modules"), MAX_MODULES, phase, "modules");
        Map<String, CommCareForm> forms = new LinkedHashMap<>();
        int observed = 0;
        for (JsonNode module : modules) {
            JsonNode definitions =
                    array(module.path("forms"), MAX_DISCOVERED_FORMS, phase, "module forms");
            for (JsonNode definition : definitions) {
                if (++observed > MAX_DISCOVERED_FORMS) {
                    throw phase.failure("application has too many form definitions");
                }
                String namespace = text(definition.path("xmlns"), 2048, phase, "form namespace");
                if (!CommCareForm.validNamespace(namespace)) {
                    throw phase.failure("invalid form namespace");
                }
                String label = formLabel(definition.path("name"), phase);
                CommCareForm current = forms.get(namespace);
                if (current == null || (current.label == null && label != null)) {
                    forms.put(namespace, new CommCareForm(namespace, label));
                }
                if (forms.size() > CommCareSplit.MAX_NAMESPACES) {
                    throw phase.failure("application has too many form namespaces");
                }
            }
        }
        return List.copyOf(forms.values());
    }

    private static String formLabel(JsonNode names, CommCarePhase phase)
            throws CommCareReadException {
        if (names.isMissingNode() || names.isNull()) {
            return null;
        }
        if (!names.isObject() || names.size() > 128) {
            throw phase.failure("invalid form name translations");
        }
        String chosen = null;
        String language = null;
        for (Iterator<Map.Entry<String, JsonNode>> fields = names.fields(); fields.hasNext(); ) {
            Map.Entry<String, JsonNode> entry = fields.next();
            JsonNode value = entry.getValue();
            if (value.isNull() || (value.isTextual() && value.textValue().isBlank())) {
                continue;
            }
            String label = text(value, 1024, phase, "form label");
            if (language == null
                    || (!language.equals("en")
                            && (entry.getKey().equals("en")
                                    || entry.getKey().compareTo(language) < 0))) {
                chosen = label.strip();
                language = entry.getKey();
            }
        }
        return chosen;
    }

    private static CommCarePage data(
            JsonNode root,
            CommCareConfig config,
            CommCareSplit state,
            Set<String> knownFormIds,
            HttpUrl request,
            String tableId,
            String fingerprint)
            throws CommCareReadException {
        CommCarePhase phase = state.phase;
        int limit = state.limit(config);
        JsonNode records = array(root.path("objects"), limit, phase, "objects");
        JsonNode meta = root.path("meta");
        JsonNode count = meta.path("total_count");
        if (!meta.isObject()
                || !count.isIntegralNumber()
                || !count.canConvertToLong()
                || count.longValue() < 0
                || integer(meta.path("offset"), phase, "meta offset") != state.offset
                || integer(meta.path("limit"), phase, "meta limit") != limit
                || !meta.has("next")) {
            throw phase.failure("invalid native pagination metadata");
        }
        Integer offset = continuation(request, meta.get("next"), state, limit);
        long total = count.longValue();
        if (total > state.windowCapacity(config)) {
            if (state.offset != 0 || state.published != 0) {
                throw phase.failure("window grew beyond max_window_rows during pagination");
            }
            return new CommCarePage(List.of(), state.divide(), Set.of(), fingerprint);
        }
        if ((offset != null && offset >= state.windowCapacity(config))
                || (offset == null && total > (long) state.offset + limit)) {
            throw phase.failure("inconsistent continuation for the reported window size");
        }
        List<SeaTunnelRow> output = new ArrayList<>(records.size());
        Set<String> pageIds = new HashSet<>();
        Set<String> discovered = new HashSet<>();
        boolean formPage = phase == CommCarePhase.FORMS;
        for (JsonNode record : records) {
            if (!record.isObject()
                    || !config.project.equals(
                            text(record.path("domain"), 128, phase, "record domain"))) {
                throw phase.failure("record did not belong to the requested project");
            }
            String id =
                    formPage
                            ? text(record.path("id"), 512, phase, "form ID")
                            : caseId(record, phase);
            String digest = CommCareConfig.digest(id);
            if (!pageIds.add(digest) || state.previousPageIds.contains(digest)) {
                throw phase.failure("record identity repeated within or across adjacent pages");
            }
            String indexedOn = text(record.path("indexed_on"), 48, phase, "indexed_on");
            Instant time = CommCareConfig.providerTime(indexedOn);
            if (time == null) {
                throw phase.failure("invalid record indexed_on timestamp");
            }
            if (formPage) {
                validateForm(config, state.form(), record, phase);
            }
            boolean inWindow = !time.isBefore(state.windowStart) && time.isBefore(state.windowEnd);
            boolean selected;
            if (formPage) {
                if (inWindow && config.cases) {
                    if (knownFormIds.contains(digest)) {
                        throw phase.failure("form ID repeated within the application scan");
                    }
                    discovered.add(digest);
                    if (knownFormIds.size() + discovered.size() > config.maxFormIds) {
                        throw phase.failure("case form index exceeds max_form_ids");
                    }
                }
                selected = config.forms && inWindow;
            } else {
                selected = containsFormId(record, knownFormIds, phase) && inWindow;
            }
            if (selected) {
                CommCareForm form = formPage ? state.form() : null;
                SeaTunnelRow row =
                        new SeaTunnelRow(
                                new Object[] {
                                    phase.tag,
                                    id,
                                    config.application,
                                    form == null ? null : form.namespace,
                                    form == null ? null : form.label,
                                    time.toString(),
                                    CommCareJson.record(record, phase)
                                });
                row.setTableId(tableId);
                output.add(row);
            }
        }
        CommCareSplit next =
                offset == null
                        ? state.afterWindow(
                                config, !knownFormIds.isEmpty() || !discovered.isEmpty())
                        : state.nextOffset(offset, pageIds);
        return new CommCarePage(output, next, Set.copyOf(discovered), fingerprint);
    }

    private static void validateForm(
            CommCareConfig config, CommCareForm expected, JsonNode record, CommCarePhase phase)
            throws CommCareReadException {
        if (!config.application.equals(
                text(record.path("app_id"), 128, phase, "form application ID"))) {
            throw phase.failure("form did not belong to the requested application");
        }
        JsonNode form = record.path("form");
        if (!form.isObject()
                || !expected.namespace.equals(
                        text(form.path("@xmlns"), 2048, phase, "submission namespace"))) {
            throw phase.failure("form did not belong to the requested namespace");
        }
    }

    private static String caseId(JsonNode row, CommCarePhase phase) throws CommCareReadException {
        JsonNode id = row.path("id");
        JsonNode caseId = row.path("case_id");
        if (id.isMissingNode() || id.isNull()) {
            return text(caseId, 512, phase, "case ID");
        }
        String value = text(id, 512, phase, "case ID");
        if (!caseId.isMissingNode()
                && !caseId.isNull()
                && !value.equals(text(caseId, 512, phase, "case ID"))) {
            throw phase.failure("case ID fields disagree");
        }
        return value;
    }

    private static boolean containsFormId(JsonNode row, Set<String> ids, CommCarePhase phase)
            throws CommCareReadException {
        JsonNode links = array(row.path("xform_ids"), MAX_CASE_LINKS, phase, "case xform_ids");
        boolean found = false;
        for (JsonNode link : links) {
            String id = text(link, 512, phase, "case form ID");
            if (!found) {
                found = ids.contains(CommCareConfig.digest(id));
            }
        }
        return found;
    }

    private static Integer continuation(
            HttpUrl current, JsonNode next, CommCareSplit state, int limit)
            throws CommCareReadException {
        if (next.isNull()) {
            return null;
        }
        CommCarePhase phase = state.phase;
        String reference = text(next, 16384, phase, "next link");
        HttpUrl link;
        try {
            URI raw = URI.create(reference);
            String expected = current.encodedPath();
            if (raw.getRawFragment() != null
                    || raw.getRawUserInfo() != null
                    || (!reference.startsWith("?") && !expected.equals(raw.getRawPath()))
                    || (!raw.isAbsolute() && raw.getRawAuthority() != null)) {
                throw phase.failure("continuation changed the project, resource or origin");
            }
            link = current.resolve(reference);
        } catch (IllegalArgumentException invalid) {
            throw phase.failure("invalid continuation URI");
        }
        if (link == null
                || !link.isHttps()
                || !current.host().equals(link.host())
                || link.port() != current.port()
                || !current.encodedPath().equals(link.encodedPath())
                || !link.username().isEmpty()
                || !link.password().isEmpty()) {
            throw phase.failure("continuation changed the project, resource or origin");
        }
        for (String key : link.queryParameterNames()) {
            List<String> values = link.queryParameterValues(key);
            if (values.size() != 1
                    || (!key.equals("offset")
                            && !values.equals(current.queryParameterValues(key)))) {
                throw phase.failure("continuation changed a fixed query or repeated a parameter");
            }
        }
        String rawOffset = link.queryParameter("offset");
        if (rawOffset == null
                || !DECIMAL.matcher(rawOffset).matches()
                || Integer.parseInt(rawOffset) != state.offset + limit) {
            throw phase.failure("continuation offset did not advance by one native page");
        }
        return state.offset + limit;
    }

    private static int integer(JsonNode node, CommCarePhase phase, String key)
            throws CommCareReadException {
        if (!node.isIntegralNumber() || !node.canConvertToInt()) {
            throw phase.failure("invalid " + key);
        }
        return node.intValue();
    }

    private static String text(JsonNode node, int limit, CommCarePhase phase, String key)
            throws CommCareReadException {
        if (!node.isTextual() || node.textValue().isBlank() || node.textValue().length() > limit) {
            throw phase.failure("missing or invalid " + key);
        }
        return node.textValue();
    }

    private static JsonNode array(JsonNode node, int limit, CommCarePhase phase, String key)
            throws CommCareReadException {
        if (!node.isArray() || node.size() > limit) {
            throw phase.failure("invalid or oversized " + key);
        }
        return node;
    }
}
