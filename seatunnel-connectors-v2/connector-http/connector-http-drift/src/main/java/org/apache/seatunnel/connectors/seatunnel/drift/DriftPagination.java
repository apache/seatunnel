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
package org.apache.seatunnel.connectors.seatunnel.drift;

import org.apache.seatunnel.shade.com.fasterxml.jackson.databind.JsonNode;

import java.net.URI;
import java.net.URLDecoder;
import java.net.URLEncoder;
import java.nio.charset.StandardCharsets;
import java.util.Arrays;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Set;
import java.util.StringJoiner;
import java.util.TreeMap;

/**
 * Validates each native continuation before allowing another credential-bearing request.
 *
 * <p>Provider links can only supply paging state for a fixed API host and resource. Contact
 * continuations keep the same email query.
 */
final class DriftPagination {
    static final int MAX_QUERY = 4096;
    private static final int MAX_TOKEN = 2048;
    private static final Set<String> CONTACT_POSITION =
            Set.of("cursor", "next", "page", "page_token", "offset", "index");

    private DriftPagination() {}

    /**
     * Builds a fixed-path GET target from validated resource-bound paging state.
     *
     * <p>The source supplies its own host and authentication header separately.
     */
    static String target(DriftResource resource, DriftConfig config, String cursor, Long parent) {
        switch (resource) {
            case ACCOUNTS:
                return resource.path
                        + "?"
                        + (cursor == null ? "" : "index=" + index(cursor, resource) + "&")
                        + "size="
                        + config.accountPageSize;
            case CONVERSATIONS:
                return resource.path
                        + "?"
                        + (cursor == null
                                ? "limit=" + config.conversationPageSize
                                : "page_token=" + encode(token(cursor, resource)));
            case USERS:
                if (cursor != null) {
                    throw resource.failure("invalid checkpoint continuation");
                }
                return resource.path;
            case CONTACTS:
                Map<String, String> paging = query(cursor, resource);
                String suffix = cursor == null ? "" : "&" + contactPosition(paging, config.email);
                return resource.path + "?email=" + encode(config.email) + suffix;
            case MESSAGES:
                if (parent == null || parent <= 0) {
                    throw resource.failure("invalid conversation checkpoint");
                }
                return resource.path
                        + "/"
                        + parent
                        + "/messages"
                        + (cursor == null ? "" : "?next=" + encode(token(cursor, resource)));
            default:
                throw resource.failure("unsupported continuation");
        }
    }

    /**
     * Reads each resource's documented continuation envelope.
     *
     * <p>Page length never overrides an explicit continuation.
     */
    static String next(
            DriftResource resource,
            DriftConfig config,
            String current,
            JsonNode response,
            List<String> headers) {
        switch (resource) {
            case ACCOUNTS:
                return nextAccount(config, current, response.path("data").path("next"));
            case CONVERSATIONS:
                return nextConversation(config, response.path("links"));
            case CONTACTS:
                String contact = linkTarget(headers);
                return contact == null
                        ? null
                        : contactPosition(scopedQuery(resource, contact), config.email);
            case MESSAGES:
                return nextMessage(response.path("pagination"));
            default:
                return null;
        }
    }

    private static String nextAccount(DriftConfig config, String current, JsonNode next) {
        DriftResource resource = DriftResource.ACCOUNTS;
        String reference = optionalText(next, resource);
        if (reference == null) {
            return null;
        }
        Map<String, String> params = scopedQuery(resource, reference);
        if (!params.keySet().equals(Set.of("index", "size"))
                || !Integer.toString(config.accountPageSize).equals(params.get("size"))) {
            throw resource.failure("continuation changes the account page size or query scope");
        }
        long value = index(params.get("index"), resource);
        if (value <= (current == null ? 0 : index(current, resource))) {
            throw resource.failure("continuation index did not advance");
        }
        return Long.toString(value);
    }

    private static String nextConversation(DriftConfig config, JsonNode links) {
        DriftResource resource = DriftResource.CONVERSATIONS;
        if (absent(links)) {
            return null;
        }
        if (!links.isObject()) {
            throw resource.failure("invalid links response");
        }
        String reference = optionalText(links.path("next"), resource);
        if (reference == null) {
            return null;
        }
        Map<String, String> params = scopedQuery(resource, reference);
        String next = params.remove("page_token");
        String limit = params.remove("limit");
        if (!params.isEmpty()
                || limit != null && !Integer.toString(config.conversationPageSize).equals(limit)) {
            throw resource.failure("continuation changes the conversation query scope");
        }
        return token(next, resource);
    }

    private static String nextMessage(JsonNode pagination) {
        DriftResource resource = DriftResource.MESSAGES;
        if (absent(pagination)) {
            return null;
        }
        if (!pagination.isObject()) {
            throw resource.failure("invalid pagination response");
        }
        JsonNode cursor = pagination.path("next");
        String next =
                cursor.isIntegralNumber() && cursor.canConvertToLong() && cursor.longValue() > 0
                        ? cursor.asText()
                        : optionalText(cursor, resource);
        JsonNode more = pagination.path("more");
        if (!absent(more) && (!more.isBoolean() || more.booleanValue() != (next != null))) {
            throw resource.failure("inconsistent pagination.more and pagination.next");
        }
        return next == null ? null : token(next, resource);
    }

    private static Map<String, String> scopedQuery(DriftResource resource, String target) {
        if (target.length() > MAX_QUERY) {
            throw resource.failure("continuation URI exceeds the supported length");
        }
        try {
            URI base = URI.create("https://" + resource.host + resource.path);
            URI reference = URI.create(target);
            URI resolved =
                    target.startsWith("?") ? URI.create(base + target) : base.resolve(reference);
            if (!"https".equalsIgnoreCase(resolved.getScheme())
                    || !resource.host.equalsIgnoreCase(resolved.getHost())
                    || resolved.getPort() != -1 && resolved.getPort() != 443
                    || resolved.getRawUserInfo() != null
                    || resolved.getRawFragment() != null
                    || !resource.path.equals(resolved.getRawPath())
                    || resolved.getRawQuery() == null) {
                throw resource.failure("continuation changes origin or resource path");
            }
            return query(resolved.getRawQuery(), resource);
        } catch (IllegalArgumentException ex) {
            throw resource.failure("invalid continuation URI");
        }
    }

    private static Map<String, String> query(String raw, DriftResource resource) {
        Map<String, String> params = new TreeMap<>();
        if (raw == null) {
            return params;
        }
        if (raw.length() > MAX_QUERY) {
            throw resource.failure("continuation query exceeds the supported length");
        }
        try {
            for (String field : raw.split("&", -1)) {
                int equals = field.indexOf('=');
                if (equals < 1) {
                    throw resource.failure("invalid continuation query");
                }
                String key = decode(field.substring(0, equals));
                String value = decode(field.substring(equals + 1));
                if (params.putIfAbsent(key, value) != null) {
                    throw resource.failure("duplicate continuation query parameter");
                }
            }
            return params;
        } catch (IllegalArgumentException ex) {
            throw resource.failure("invalid continuation query");
        }
    }

    private static String contactPosition(Map<String, String> params, String email) {
        DriftResource resource = DriftResource.CONTACTS;
        String supplied = params.remove("email");
        if (supplied != null && !email.equals(supplied)) {
            throw resource.failure("next Link changes the contact email scope");
        }
        if (params.keySet().stream().noneMatch(CONTACT_POSITION::contains)) {
            throw resource.failure("next Link is missing a contact cursor");
        }
        StringJoiner encoded = new StringJoiner("&");
        for (Map.Entry<String, String> field : params.entrySet()) {
            String name = field.getKey();
            if (CONTACT_POSITION.contains(name)) {
                encoded.add(name + "=" + encode(token(field.getValue(), resource)));
            } else if ("limit".equals(name)) {
                encoded.add("limit=" + index(field.getValue(), resource));
            } else {
                throw resource.failure("next Link changes the contact query scope");
            }
        }
        String position = encoded.toString();
        if (position.length() > MAX_QUERY) {
            throw resource.failure("continuation query exceeds the supported length");
        }
        return position;
    }

    private static String optionalText(JsonNode value, DriftResource resource) {
        if (absent(value)) {
            return null;
        }
        if (!value.isTextual()) {
            throw resource.failure("invalid continuation type");
        }
        return value.textValue().isEmpty() ? null : value.textValue();
    }

    private static boolean absent(JsonNode value) {
        return value.isMissingNode() || value.isNull();
    }

    private static String token(String value, DriftResource resource) {
        if (value == null || value.length() > MAX_TOKEN || !value.matches("[!-~]+")) {
            throw resource.failure("invalid continuation token");
        }
        return value;
    }

    private static long index(String value, DriftResource resource) {
        if (value != null && value.matches("[1-9][0-9]{0,18}")) {
            try {
                return Long.parseLong(value);
            } catch (NumberFormatException ex) {
                throw resource.failure("invalid continuation index");
            }
        }
        throw resource.failure("invalid continuation index");
    }

    private static String decode(String value) {
        // A provider URI can contain a literal plus as part of its opaque paging token.
        return URLDecoder.decode(value.replace("+", "%2B"), StandardCharsets.UTF_8);
    }

    private static String encode(String value) {
        return URLEncoder.encode(value, StandardCharsets.UTF_8);
    }

    /**
     * Finds the unique next relation in contact response headers.
     *
     * <p>The API has emitted single-quoted relation tokens as well as RFC quoted strings.
     */
    private static String linkTarget(List<String> headers) {
        DriftResource resource = DriftResource.CONTACTS;
        String target = null;
        for (String value : headers) {
            Scanner line = new Scanner(resource, value);
            while (line.hasMore()) {
                String reference = line.reference();
                String rel = null;
                boolean anchor = false;
                while (line.take(';')) {
                    String name = line.token().toLowerCase(Locale.ROOT);
                    String parameter = line.take('=') ? line.value() : null;
                    if ("rel".equals(name)) {
                        if (rel != null || parameter == null || parameter.isBlank()) {
                            throw resource.failure("invalid Link relation");
                        }
                        rel = parameter;
                    }
                    anchor |= "anchor".equals(name);
                }
                if (rel != null && rel.length() > 2 && rel.startsWith("'") && rel.endsWith("'")) {
                    rel = rel.substring(1, rel.length() - 1);
                }
                long next =
                        rel == null
                                ? 0
                                : Arrays.stream(rel.trim().split("\\s+"))
                                        .filter("next"::equalsIgnoreCase)
                                        .count();
                if (next > 0) {
                    if (target != null || anchor || next > 1) {
                        throw resource.failure("ambiguous next Link");
                    }
                    target = reference;
                }
                line.delimiter();
            }
        }
        return target;
    }

    /**
     * Reads one Link field without interpreting comma and semicolon inside protected positions.
     *
     * <p>Invalid escapes and an incomplete field fail without including raw header data.
     */
    private static final class Scanner {
        private final DriftResource resource;
        private final String text;
        private int at;

        Scanner(DriftResource resource, String text) {
            this.resource = resource;
            this.text = text;
        }

        boolean hasMore() {
            whitespace();
            return at < text.length();
        }

        String reference() {
            if (!take('<')) {
                throw bad();
            }
            int end = text.indexOf('>', at);
            if (end <= at) {
                throw bad();
            }
            String value = text.substring(at, end);
            at = end + 1;
            return value;
        }

        boolean take(char marker) {
            whitespace();
            if (at < text.length() && text.charAt(at) == marker) {
                ++at;
                return true;
            }
            return false;
        }

        String token() {
            whitespace();
            int first = at;
            while (at < text.length() && tokenCharacter(text.charAt(at))) {
                ++at;
            }
            if (at == first) {
                throw bad();
            }
            return text.substring(first, at);
        }

        String value() {
            if (!take('"')) {
                return token();
            }
            StringBuilder parsed = new StringBuilder();
            while (at < text.length()) {
                char ch = text.charAt(at++);
                if (ch == '"') {
                    return parsed.toString();
                }
                if (ch == '\\') {
                    if (at == text.length()) {
                        throw bad();
                    }
                    ch = text.charAt(at++);
                }
                if (ch < 32 && ch != '\t' || ch == 127) {
                    throw bad();
                }
                parsed.append(ch);
            }
            throw bad();
        }

        void delimiter() {
            if (hasMore() && (!take(',') || !hasMore())) {
                throw bad();
            }
        }

        private void whitespace() {
            while (at < text.length() && (text.charAt(at) == ' ' || text.charAt(at) == '\t')) {
                ++at;
            }
        }

        private static boolean tokenCharacter(char ch) {
            return ch >= 'a' && ch <= 'z'
                    || ch >= 'A' && ch <= 'Z'
                    || ch >= '0' && ch <= '9'
                    || "!#$%&'*+-.^_|~".indexOf(ch) >= 0
                    || ch == 96;
        }

        private DriftException bad() {
            return resource.failure("malformed Link header");
        }
    }
}
