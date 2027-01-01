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

package org.apache.seatunnel.connectors.seatunnel.devinai;

import org.apache.seatunnel.api.configuration.Option;
import org.apache.seatunnel.api.configuration.ReadonlyConfig;

import java.io.Serializable;
import java.nio.file.InvalidPathException;
import java.nio.file.Path;
import java.time.Instant;
import java.time.format.DateTimeParseException;
import java.util.List;
import java.util.regex.Pattern;

import static org.apache.seatunnel.connectors.seatunnel.devinai.DevinAISourceOptions.CONNECT_TIMEOUT_MS;
import static org.apache.seatunnel.connectors.seatunnel.devinai.DevinAISourceOptions.MAX_ATTEMPTS;
import static org.apache.seatunnel.connectors.seatunnel.devinai.DevinAISourceOptions.MAX_PAGES;
import static org.apache.seatunnel.connectors.seatunnel.devinai.DevinAISourceOptions.MAX_RESPONSE_BYTES;
import static org.apache.seatunnel.connectors.seatunnel.devinai.DevinAISourceOptions.ORG_ID;
import static org.apache.seatunnel.connectors.seatunnel.devinai.DevinAISourceOptions.PAGE_SIZE;
import static org.apache.seatunnel.connectors.seatunnel.devinai.DevinAISourceOptions.READ_TIMEOUT_MS;
import static org.apache.seatunnel.connectors.seatunnel.devinai.DevinAISourceOptions.REQUEST_DEADLINE_MS;
import static org.apache.seatunnel.connectors.seatunnel.devinai.DevinAISourceOptions.RESOURCE;
import static org.apache.seatunnel.connectors.seatunnel.devinai.DevinAISourceOptions.START_DATE;
import static org.apache.seatunnel.connectors.seatunnel.devinai.DevinAISourceOptions.TLS_TRUST_CERTIFICATE;
import static org.apache.seatunnel.connectors.seatunnel.devinai.DevinAISourceOptions.TOKEN;

/**
 * Validates one resource of the Devin v3 organization API.
 *
 * <p>The checkpoint scope covers enumeration settings while allowing credential rotation with the
 * same native read permissions.
 */
final class DevinAIConfig implements Serializable {
    private static final long serialVersionUID = 1L;
    private static final Pattern ORGANIZATION = Pattern.compile("org-[A-Za-z0-9_-]{1,252}");
    private static final Pattern TOKEN_PATTERN = Pattern.compile("cog_[A-Za-z0-9._~+/=-]{1,4092}");

    final String host = "api.devin.ai";
    final String token;
    final String org;
    final Resource resource;
    final Long first;
    final int pageSize;
    final int maxPages;
    final int connectTimeout;
    final int readTimeout;
    final int deadlineMs;
    final int maxAttempts;
    final int maxBytes;
    final String trustCertificate;
    final String scope;

    DevinAIConfig(ReadonlyConfig options) {
        token = options.get(TOKEN);
        if (token == null || !TOKEN_PATTERN.matcher(token).matches()) {
            throw invalid("token must be a valid v3 cog_ Bearer credential");
        }
        org = options.get(ORG_ID);
        if (org == null || !ORGANIZATION.matcher(org).matches()) {
            throw invalid("org_id must start with org- and contain only URL-safe ID characters");
        }
        resource = Resource.of(options.get(RESOURCE));
        String start = options.getOptional(START_DATE).orElse(null);
        if (start != null && !resource.sessions()) {
            throw invalid(
                    "start_date only applies to sessions, sessions_insights and session_messages");
        }
        first = start == null ? null : lowerBound(start);
        pageSize = number(options, PAGE_SIZE, 1, 200);
        maxPages = number(options, MAX_PAGES, 1, 100000);
        connectTimeout = number(options, CONNECT_TIMEOUT_MS, 1, 120000);
        readTimeout = number(options, READ_TIMEOUT_MS, 1, 300000);
        deadlineMs = number(options, REQUEST_DEADLINE_MS, 1, 300000);
        maxAttempts = number(options, MAX_ATTEMPTS, 1, 10);
        maxBytes = number(options, MAX_RESPONSE_BYTES, 1024, 32 * 1024 * 1024);
        trustCertificate =
                options.getOptional(TLS_TRUST_CERTIFICATE)
                        .map(DevinAIConfig::certificate)
                        .orElse(null);
        scope =
                DevinAIJson.fingerprint(
                        List.of(
                                org,
                                resource.id,
                                String.valueOf(first),
                                Integer.toString(pageSize),
                                Integer.toString(maxPages)));
    }

    private static long lowerBound(String value) {
        try {
            Instant parsed = Instant.parse(value);
            long second = parsed.getEpochSecond() + (parsed.getNano() == 0 ? 0 : 1);
            if (parsed.getEpochSecond() >= 0 && second <= 253402300799L) {
                return second;
            }
        } catch (DateTimeParseException ignored) {
            // Report the option key without displaying the configured value.
        }
        throw invalid("start_date must be an ISO-8601 instant from 1970 through 9999");
    }

    private static String certificate(String value) {
        try {
            if (Path.of(value).isAbsolute()) {
                return value;
            }
        } catch (InvalidPathException ignored) {
            // Do not expose a worker filesystem path.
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
        return new IllegalArgumentException("DevinAI source: " + reason);
    }

    /**
     * Binds each public resource to a native endpoint and row identity.
     *
     * <p>Session messages use a separate parent listing and a per-session path.
     */
    enum Resource {
        SESSIONS("sessions", "/sessions", "session_id"),
        SESSIONS_INSIGHTS("sessions_insights", "/sessions/insights", "session_id"),
        SESSION_MESSAGES("session_messages", "/sessions", "event_id"),
        PLAYBOOKS("playbooks", "/playbooks", "playbook_id"),
        SECRETS("secrets", "/secrets", "secret_id"),
        KNOWLEDGE_NOTES("knowledge_notes", "/knowledge/notes", "note_id");

        final String id;
        final String path;
        final String key;

        Resource(String id, String path, String key) {
            this.id = id;
            this.path = path;
            this.key = key;
        }

        boolean sessions() {
            return this == SESSIONS || this == SESSIONS_INSIGHTS || this == SESSION_MESSAGES;
        }

        static Resource of(String value) {
            for (Resource resource : values()) {
                if (resource.id.equals(value)) {
                    return resource;
                }
            }
            throw invalid(
                    "resource must be sessions, sessions_insights, session_messages, playbooks, secrets or knowledge_notes");
        }
    }
}
