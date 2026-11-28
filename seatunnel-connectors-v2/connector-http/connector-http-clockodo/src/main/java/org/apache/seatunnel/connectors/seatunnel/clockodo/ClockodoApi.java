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
package org.apache.seatunnel.connectors.seatunnel.clockodo;

import org.apache.seatunnel.shade.com.fasterxml.jackson.databind.JsonNode;

import java.time.LocalDate;
import java.time.format.DateTimeParseException;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Set;

import static org.apache.seatunnel.connectors.seatunnel.clockodo.ClockodoResource.CUSTOMERS_PROJECTS;
import static org.apache.seatunnel.connectors.seatunnel.clockodo.ClockodoResource.ENTRIES;
import static org.apache.seatunnel.connectors.seatunnel.clockodo.ClockodoResource.HOLIDAYS_CARRY;
import static org.apache.seatunnel.connectors.seatunnel.clockodo.ClockodoResource.NON_BUSINESS_DAYS;
import static org.apache.seatunnel.connectors.seatunnel.clockodo.ClockodoResource.OVERTIME_CARRY;
import static org.apache.seatunnel.connectors.seatunnel.clockodo.ClockodoResource.USERS;
import static org.apache.seatunnel.connectors.seatunnel.clockodo.ClockodoResource.USER_REPORTS;
import static org.apache.seatunnel.connectors.seatunnel.clockodo.ClockodoResource.WORK_TIMES;

/**
 * Reads and validates a complete Clockodo response before exposing any rows to the reader.
 *
 * <p>Native time, year, user and paging parameters are applied only to their own operations.
 */
final class ClockodoApi {
    private final ClockodoConfig config;
    private final ClockodoHttp http;

    ClockodoApi(ClockodoConfig config, ClockodoHttp http) {
        this.config = config;
        this.http = http;
    }

    /**
     * Validates the response shape, scope and metadata before returning its rows.
     *
     * <p>A work-time slice is checked for completeness without sending pagination parameters.
     */
    Page read(
            ClockodoResource resource,
            ClockodoSplit split,
            ClockodoSplit.Position position,
            String user,
            long deadline)
            throws InterruptedException {
        int limit =
                resource.paged() ? Math.min(config.pageSize, resource.pageCap) : config.maxItems;
        JsonNode body =
                http.request(resource, target(resource, split, position, user, limit), deadline);
        if (!body.isObject() || body.has("errors")) {
            throw resource.failure("expected a successful JSON object");
        }
        if (resource == CUSTOMERS_PROJECTS) {
            for (String key : List.of("add", "report", "edit")) {
                JsonNode access = body.path(key);
                if (!access.isBoolean() && !access.isObject()) {
                    throw resource.failure("invalid customer and project access object");
                }
            }
            return new Page(List.of(row(resource, split, user, body)), body, null, -1, -1, true);
        }
        JsonNode items = body.path(resource.array);
        if (!items.isArray()) {
            throw resource.failure("expected the native response array");
        }
        if (items.size() > limit) {
            throw resource.failure(
                    resource.paged()
                            ? "response exceeds the requested page size"
                            : "response exceeds max_unpaginated_items");
        }
        int pages = -1;
        long total = -1;
        boolean last = true;
        if (resource.paged() || resource == WORK_TIMES) {
            JsonNode paging = body.path("paging");
            long perPage = number(resource, paging, "items_per_page");
            long countPages = number(resource, paging, "count_pages");
            long countItems = number(resource, paging, "count_items");
            if (number(resource, paging, "current_page") != position.page
                    || perPage == 0
                    || items.size() > perPage
                    || position.page > Math.max(1, countPages)
                    || countPages == 0 && countItems != 0) {
                throw resource.failure("inconsistent paging metadata");
            }
            if (resource == WORK_TIMES) {
                if (countPages > 1 || countItems != items.size()) {
                    throw resource.failure("work-time slice has an unaddressable continuation");
                }
            } else {
                if (countPages > config.maxPages) {
                    throw resource.failure("collection exceeds max_pages_per_collection");
                }
                pages = (int) countPages;
                total = countItems;
                last = position.page == Math.max(1, pages);
                if (perPage != limit
                        || countItems > (long) pages * limit
                        || position.pages >= 0
                                && (pages != position.pages || total != position.total)
                        || position.consumed + items.size() > total
                        || last && position.consumed + items.size() != total) {
                    throw resource.failure("inconsistent paging totals");
                }
            }
        }

        String identity = ClockodoConfig.hash(items.toString());
        if (!items.isEmpty() && position.seen.contains(identity)) {
            throw resource.failure("repeated nonempty page");
        }
        List<Row> rows = new ArrayList<>(items.size());
        Set<String> identities = new HashSet<>();
        for (JsonNode item : items) {
            http.remaining(resource, deadline);
            Row row = row(resource, split, user, item);
            String key = row.id;
            if (resource == USER_REPORTS) {
                key = row.user;
            } else if (resource == WORK_TIMES) {
                key = item.path("date").textValue();
            }
            if (key != null && !identities.add(key)) {
                throw resource.failure("duplicate record identity in the response");
            }
            rows.add(row);
        }
        http.remaining(resource, deadline);
        return new Page(rows, body, identity, pages, total, last);
    }

    private static String target(
            ClockodoResource resource,
            ClockodoSplit split,
            ClockodoSplit.Position position,
            String user,
            int limit) {
        String path = "/api" + resource.path;
        if (resource == CUSTOMERS_PROJECTS) {
            return path.replace("{user}", user);
        }
        if (resource == WORK_TIMES) {
            return path
                    + "?users_id="
                    + user
                    + "&date_since="
                    + split.workStart
                    + "&date_until="
                    + split.workEnd();
        }
        if (resource.perYear()) {
            return path + "?year=" + split.year();
        }
        if (!resource.paged()) {
            return path;
        }
        String request = path + "?page=" + position.page + "&items_per_page=" + limit;
        if (resource == ENTRIES) {
            return request + "&time_since=" + split.entrySince + "&time_until=" + split.entryUntil;
        }
        return request;
    }

    private static Row row(
            ClockodoResource resource, ClockodoSplit split, String user, JsonNode item) {
        if (!item.isObject()) {
            throw resource.failure("expected a record object");
        }
        String id =
                resource.perUser() || resource == USER_REPORTS
                        ? null
                        : nativeId(resource, item, "id", true);
        String nativeUser =
                nativeId(
                        resource,
                        item,
                        "users_id",
                        resource == USER_REPORTS || resource == WORK_TIMES);
        if (nativeUser != null && user != null && !nativeUser.equals(user)) {
            throw resource.failure("record does not match the requested user");
        }
        if (user == null) {
            user = resource == USERS ? id : nativeUser;
        }
        String year = resource.perYear() ? String.valueOf(split.year()) : null;
        if (resource == NON_BUSINESS_DAYS
                && date(resource, item, "evaluated_date").getYear() != split.year()) {
            throw resource.failure("record does not match the requested year");
        }
        if (resource == HOLIDAYS_CARRY || resource == OVERTIME_CARRY) {
            year = String.valueOf(number(resource, item, "year"));
        }
        if (resource == WORK_TIMES) {
            LocalDate date = date(resource, item, "date");
            if (date.isBefore(split.workStart) || date.isAfter(split.workEnd())) {
                throw resource.failure("work-time date is outside the requested slice");
            }
            if (!item.path("intervals").isArray()) {
                throw resource.failure("expected the work-time intervals array");
            }
        }
        return new Row(id, user, year, item.toString());
    }

    private static LocalDate date(ClockodoResource resource, JsonNode item, String field) {
        JsonNode value = item.path(field);
        if (!value.isTextual()) {
            throw resource.failure("missing or invalid " + field);
        }
        try {
            return LocalDate.parse(value.textValue());
        } catch (DateTimeParseException ex) {
            throw resource.failure("missing or invalid " + field);
        }
    }

    private static String nativeId(
            ClockodoResource resource, JsonNode item, String key, boolean required) {
        JsonNode node = item.path(key);
        if (!required && (node.isMissingNode() || node.isNull())) {
            return null;
        }
        if (!node.isIntegralNumber() || !node.canConvertToLong() || node.longValue() <= 0) {
            throw resource.failure("missing or invalid " + key);
        }
        return node.asText();
    }

    private static long number(ClockodoResource resource, JsonNode parent, String key) {
        JsonNode node = parent.path(key);
        if (!node.isIntegralNumber() || !node.canConvertToLong() || node.longValue() < 0) {
            throw resource.failure("missing or invalid " + key);
        }
        return node.longValue();
    }

    /**
     * Holds validated rows and resume information for one response.
     *
     * <p>The complete payload digest includes metadata while the array digest detects page loops.
     */
    static final class Page {
        final List<Row> rows;
        final String digest;
        final String identity;
        final int pages;
        final long total;
        final boolean last;

        Page(List<Row> rows, JsonNode body, String identity, int pages, long total, boolean last) {
            this.rows = rows;
            this.digest = ClockodoConfig.hash(body.toString());
            this.identity = identity;
            this.pages = pages;
            this.total = total;
            this.last = last;
        }
    }

    /**
     * Carries a raw JSON record and the applicable provider identity and scope.
     *
     * <p>Account-level records may have no user, and some resources supply no record ID.
     */
    static final class Row {
        final String id;
        final String user;
        final String year;
        final String record;

        Row(String id, String user, String year, String record) {
            this.id = id;
            this.user = user;
            this.year = year;
            this.record = record;
        }
    }
}
