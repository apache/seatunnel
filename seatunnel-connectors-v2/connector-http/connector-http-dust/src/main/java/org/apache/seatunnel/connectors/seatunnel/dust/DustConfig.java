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

package org.apache.seatunnel.connectors.seatunnel.dust;

import org.apache.seatunnel.api.configuration.Option;
import org.apache.seatunnel.api.configuration.ReadonlyConfig;

import java.io.Serializable;
import java.nio.file.InvalidPathException;
import java.nio.file.Path;
import java.time.Instant;
import java.time.LocalDate;
import java.time.ZoneOffset;
import java.time.format.DateTimeParseException;
import java.util.List;
import java.util.regex.Pattern;

import static org.apache.seatunnel.connectors.seatunnel.dust.DustSourceOptions.CONNECT_TIMEOUT_MS;
import static org.apache.seatunnel.connectors.seatunnel.dust.DustSourceOptions.END_DATE;
import static org.apache.seatunnel.connectors.seatunnel.dust.DustSourceOptions.MAX_ATTEMPTS;
import static org.apache.seatunnel.connectors.seatunnel.dust.DustSourceOptions.MAX_DAYS;
import static org.apache.seatunnel.connectors.seatunnel.dust.DustSourceOptions.MAX_RESPONSE_BYTES;
import static org.apache.seatunnel.connectors.seatunnel.dust.DustSourceOptions.MAX_ROWS_PER_EXPORT;
import static org.apache.seatunnel.connectors.seatunnel.dust.DustSourceOptions.READ_TIMEOUT_MS;
import static org.apache.seatunnel.connectors.seatunnel.dust.DustSourceOptions.REGION;
import static org.apache.seatunnel.connectors.seatunnel.dust.DustSourceOptions.REQUEST_DEADLINE_MS;
import static org.apache.seatunnel.connectors.seatunnel.dust.DustSourceOptions.RESOURCE;
import static org.apache.seatunnel.connectors.seatunnel.dust.DustSourceOptions.START_DATE;
import static org.apache.seatunnel.connectors.seatunnel.dust.DustSourceOptions.TLS_TRUST_CERTIFICATE;
import static org.apache.seatunnel.connectors.seatunnel.dust.DustSourceOptions.TOKEN;
import static org.apache.seatunnel.connectors.seatunnel.dust.DustSourceOptions.WORKSPACE_ID;

/**
 * Validates a Dust workspace, analytics table and its inclusive UTC interval.
 *
 * <p>A checkpoint freezes the effective upper bound and binds the workspace, credential, resource
 * and configured interval.
 */
final class DustConfig implements Serializable {
    private static final long serialVersionUID = 1L;
    private static final Pattern DATE = Pattern.compile("[0-9]{4}-[0-9]{2}-[0-9]{2}");
    private static final Pattern WORKSPACE = Pattern.compile("[A-Za-z0-9_-]{1,128}");
    static final long MIN_DAY = LocalDate.of(1, 1, 1).toEpochDay();
    static final long MAX_DAY = LocalDate.of(9999, 12, 31).toEpochDay();

    final String host;
    final String workspace;
    final String token;
    final Resource resource;
    final long first;
    final Long configuredEnd;
    final int maxDays;
    final int maxRows;
    final int connectTimeout;
    final int readTimeout;
    final int deadlineMs;
    final int maxAttempts;
    final int maxBytes;
    final String trustCertificate;
    final String scope;

    DustConfig(ReadonlyConfig options) {
        token = options.get(TOKEN);
        if (token == null
                || token.isEmpty()
                || token.length() > 4096
                || !token.chars().allMatch(value -> value >= 33 && value <= 126)) {
            throw invalid("token must be a nonblank visible ASCII API key");
        }
        workspace = options.get(WORKSPACE_ID);
        if (workspace == null || !WORKSPACE.matcher(workspace).matches()) {
            throw invalid("workspace_id must be one alphanumeric, underscore or hyphen identifier");
        }
        String region = options.get(REGION);
        switch (region == null ? "" : region) {
            case "us":
                host = "dust.tt";
                break;
            case "eu":
                host = "eu.dust.tt";
                break;
            default:
                throw invalid("region must be us or eu");
        }
        resource = Resource.of(options.get(RESOURCE));
        first = configuredDay(options.get(START_DATE), START_DATE.key());
        configuredEnd =
                options.getOptional(END_DATE)
                        .map(value -> configuredDay(value, END_DATE.key()))
                        .orElse(null);
        maxDays = number(options, MAX_DAYS, 1, 36600);
        maxRows = number(options, MAX_ROWS_PER_EXPORT, 1, 100000);
        if (configuredEnd != null) {
            if (configuredEnd < first) {
                throw invalid("end_date precedes start_date");
            }
            checkRange(configuredEnd);
        }
        connectTimeout = number(options, CONNECT_TIMEOUT_MS, 1, 120000);
        readTimeout = number(options, READ_TIMEOUT_MS, 1, 300000);
        deadlineMs = number(options, REQUEST_DEADLINE_MS, 1, 300000);
        maxAttempts = number(options, MAX_ATTEMPTS, 1, 10);
        maxBytes = number(options, MAX_RESPONSE_BYTES, 1024, 32 * 1024 * 1024);
        trustCertificate =
                options.getOptional(TLS_TRUST_CERTIFICATE)
                        .map(DustConfig::certificate)
                        .orElse(null);
        scope =
                DustJson.fingerprint(
                        List.of(
                                token,
                                host,
                                workspace,
                                resource.id,
                                Long.toString(first),
                                configuredEnd == null ? "yesterday" : configuredEnd.toString()));
    }

    long initialEnd(Instant now) {
        long end =
                configuredEnd == null
                        ? now.atOffset(ZoneOffset.UTC).toLocalDate().minusDays(1).toEpochDay()
                        : configuredEnd;
        checkRange(end);
        return end;
    }

    void checkRange(long end) {
        if (end < MIN_DAY || end > MAX_DAY || end - first + 1 > maxDays) {
            throw invalid("date range exceeds max_days or the supported calendar");
        }
    }

    String target(long day, long end) {
        return "/api/v1/w/"
                + workspace
                + "/analytics/export?table="
                + resource.id
                + "&format=json&startDate="
                + LocalDate.ofEpochDay(day)
                + "&endDate="
                + LocalDate.ofEpochDay(resource == Resource.AGENTS ? end : day);
    }

    static LocalDate day(String value) {
        if (value == null || !DATE.matcher(value).matches()) {
            throw new DateTimeParseException("expected date", "", 0);
        }
        LocalDate day = LocalDate.parse(value);
        if (day.getYear() == 0) {
            throw new DateTimeParseException("expected a positive year", "", 0);
        }
        return day;
    }

    private static long configuredDay(String value, String field) {
        try {
            return day(value).toEpochDay();
        } catch (DateTimeParseException ignored) {
            throw invalid(field + " must be YYYY-MM-DD from year 0001 through 9999");
        }
    }

    private static String certificate(String value) {
        try {
            if (Path.of(value).isAbsolute()) {
                return value;
            }
        } catch (InvalidPathException ignored) {
            // Keep the configured path out of error messages.
        }
        throw invalid("tls_trust_certificate must be an absolute path");
    }

    private static int number(ReadonlyConfig options, Option<Integer> option, int min, int max) {
        Integer value = options.get(option);
        if (value == null || value < min || value > max) {
            throw invalid(option.key() + " is outside the permitted range");
        }
        return value;
    }

    static IllegalArgumentException invalid(String reason) {
        return new IllegalArgumentException("Dust source: " + reason);
    }

    /**
     * Binds each native export to its provider identity.
     *
     * <p>The date completes the identity for per-source, per-tool, per-skill and user snapshot
     * rows.
     */
    enum Resource {
        USAGE_METRICS("usage_metrics", "date"),
        ACTIVE_USERS("active_users", "date"),
        SOURCE("source", "source"),
        TOOL_USAGE("tool_usage", "toolName"),
        SKILL_USAGE("skill_usage", "skillName"),
        AGENTS("agents", "agentId"),
        USERS("users", "userId"),
        MESSAGES("messages", "messageId");

        final String id;
        final String identity;

        Resource(String id, String identity) {
            this.id = id;
            this.identity = identity;
        }

        static Resource of(String value) {
            for (Resource resource : values()) {
                if (resource.id.equals(value)) {
                    return resource;
                }
            }
            throw invalid("resource is not a supported analytics table");
        }
    }
}
