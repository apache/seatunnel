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

import org.apache.seatunnel.shade.com.fasterxml.jackson.databind.JsonNode;

import org.apache.seatunnel.api.table.type.SeaTunnelRow;

import okhttp3.HttpUrl;

import java.time.DateTimeException;
import java.time.Instant;
import java.time.LocalDate;
import java.time.OffsetDateTime;
import java.time.format.DateTimeFormatter;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Locale;
import java.util.Set;

/**
 * Fetches one native array and validates the complete response before publication.
 *
 * <p>The fingerprint includes filtered-out records so an offset cannot be reused with changed
 * input.
 */
final class DataScopePage {
    private static final DateTimeFormatter DAY_FIRST =
            DateTimeFormatter.ofPattern("dd/MM/uuuu", Locale.ROOT);

    final List<SeaTunnelRow> rows;
    final String fingerprint;
    final DataScopeSplit next;

    private DataScopePage(List<SeaTunnelRow> rows, String fingerprint, DataScopeSplit next) {
        this.rows = rows;
        this.fingerprint = fingerprint;
        this.next = next;
    }

    static DataScopePage read(
            DataScopeTransport http,
            DataScopeConfig options,
            DataScopeSplit state,
            DataScopeResource resource,
            String tableId,
            long deadline)
            throws DataScopeReadException, InterruptedException {
        HttpUrl.Builder request = http.target().addPathSegments(resource.path);
        LocalDate nextWindow = null;
        Instant lower = null;
        Instant upper = null;
        if (resource.dated) {
            nextWindow = state.day.plusDays(options.windowDays);
            lower = options.midnight(state.day);
            if (options.startInstant.isAfter(lower)) {
                lower = options.startInstant;
            }
            Instant nominalEnd = options.midnight(nextWindow);
            upper = nominalEnd.isBefore(state.scanEnd) ? nominalEnd : state.scanEnd;
            // Native date-only bounds may include an entire last day. Read overlapping dates
            // and clamp to the precise half-open interval before advancing its checkpoint.
            LocalDate upperDay = upper.atZone(options.zone).toLocalDate();
            LocalDate queryEnd =
                    upper.equals(options.midnight(upperDay)) ? upperDay : upperDay.plusDays(1);
            DateTimeFormatter wire =
                    resource == DataScopeResource.ANSWERS
                            ? DateTimeFormatter.ISO_LOCAL_DATE
                            : DAY_FIRST;
            request.addQueryParameter("start", wire.format(state.day.minusDays(1)))
                    .addQueryParameter("end", wire.format(queryEnd));
        }
        if (resource == DataScopeResource.ANSWERS) {
            request.addQueryParameter("limit", Integer.toString(options.pageSize))
                    .addQueryParameter("offset", Long.toString(state.offset));
        } else if (resource == DataScopeResource.LISTS && options.metadataType != null) {
            request.addQueryParameter("metadata_type", options.metadataType);
        }

        JsonNode records =
                DataScopeJson.root(http.get(resource, request.build(), deadline), resource);
        if (resource == DataScopeResource.ANSWERS && records.size() > options.pageSize) {
            throw resource.failure("answers response exceeds the requested limit");
        }
        String fingerprint = DataScopeJson.fingerprint(records, resource);
        if (state.fingerprint != null && !state.fingerprint.equals(fingerprint)) {
            throw resource.failure("replayed DataScope page has changed");
        }
        Set<String> seen = new HashSet<>();
        List<SeaTunnelRow> rows = new ArrayList<>();
        Set<String> previous = Set.copyOf(state.previousIds);
        List<String> answerIds = new ArrayList<>();
        for (JsonNode record : records) {
            String id = identity(resource, record);
            if (!seen.add(id)) {
                throw resource.failure("duplicated native ID within a response");
            }
            if (resource == DataScopeResource.ANSWERS) {
                if (previous.contains(id)) {
                    throw resource.failure("answers offset overlaps the preceding page");
                }
                answerIds.add(id);
            }
            String created = record.path("created_at").textValue();
            if (resource.dated) {
                Instant instant = createdAt(resource, options, created);
                if (instant.isBefore(lower) || !instant.isBefore(upper)) {
                    continue;
                }
            }
            SeaTunnelRow row =
                    new SeaTunnelRow(
                            new Object[] {
                                resource.resource,
                                id,
                                created,
                                DataScopeJson.record(record, resource)
                            });
            row.setTableId(tableId);
            rows.add(row);
        }
        if (state.published > rows.size()) {
            throw resource.failure("checkpoint row ordinal exceeds the replayed response");
        }
        DataScopeSplit next;
        if (resource == DataScopeResource.ANSWERS && !records.isEmpty()) {
            next = state.afterAnswerPage(records.size(), answerIds);
        } else {
            next = state.finish(options, nextWindow);
        }
        DataScopeTransport.checkDeadline(resource, deadline);
        return new DataScopePage(rows, fingerprint, next);
    }

    private static String identity(DataScopeResource resource, JsonNode record)
            throws DataScopeReadException {
        JsonNode id = record.path(resource.idField);
        if (record.isObject()) {
            if (id.isIntegralNumber() && id.bigIntegerValue().signum() > 0) {
                return id.asText();
            }
            if (resource == DataScopeResource.NOTIFICATIONS
                    && id.isTextual()
                    && !id.textValue().isBlank()
                    && id.textValue().length() <= 512) {
                return id.textValue();
            }
        }
        throw resource.failure("invalid or missing native " + resource.idField);
    }

    private static Instant createdAt(
            DataScopeResource resource, DataScopeConfig options, String text)
            throws DataScopeReadException {
        if (text == null || text.length() > 48) {
            throw resource.failure("missing or invalid created_at timestamp");
        }
        try {
            return OffsetDateTime.parse(text).toInstant();
        } catch (DateTimeException unsupportedOffsetFormat) {
            try {
                Instant time = DataScopeConfig.wallTime(text, options.zone);
                if (time != null) {
                    return time;
                }
                throw resource.failure("ambiguous or nonexistent created_at in account_timezone");
            } catch (DateTimeException unsupportedLocalFormat) {
                throw resource.failure("invalid created_at timestamp");
            }
        }
    }
}
