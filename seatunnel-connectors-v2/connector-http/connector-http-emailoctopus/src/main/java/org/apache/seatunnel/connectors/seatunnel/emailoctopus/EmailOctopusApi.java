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
package org.apache.seatunnel.connectors.seatunnel.emailoctopus;

import org.apache.seatunnel.shade.com.fasterxml.jackson.core.JsonGenerator;
import org.apache.seatunnel.shade.com.fasterxml.jackson.databind.JsonNode;
import org.apache.seatunnel.shade.com.fasterxml.jackson.databind.ObjectMapper;

import org.apache.seatunnel.api.table.catalog.TablePath;
import org.apache.seatunnel.api.table.type.SeaTunnelRow;

import java.io.IOException;
import java.io.OutputStream;
import java.net.URI;
import java.net.URISyntaxException;
import java.net.URLDecoder;
import java.net.URLEncoder;
import java.nio.charset.StandardCharsets;
import java.security.DigestOutputStream;
import java.security.MessageDigest;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

/**
 * Reads native v1.6 collections and verifies continuation before publishing any page row.
 *
 * <p>Only a checked numeric page enters state; returned URLs are never used as request targets.
 */
final class EmailOctopusApi {
    private static final ObjectMapper JSON = new ObjectMapper();
    private final EmailOctopusConfig config;
    private final EmailOctopusHttp http;

    EmailOctopusApi(EmailOctopusConfig config, EmailOctopusHttp http) {
        this.config = config;
        this.http = http;
    }

    static String target(EmailOctopusConfig config, EmailOctopusResource resource, int page) {
        return "/api/1.6/"
                + resource.key
                + "?api_key="
                + URLEncoder.encode(config.apiKey, StandardCharsets.UTF_8)
                + "&limit="
                + config.pageSize
                + "&page="
                + page;
    }
    /**
     * Validates native envelope, identities and next-page scope atomically.
     *
     * <p>Short and empty pages with an explicit continuation remain traversable.
     */
    Page read(EmailOctopusSplit split, long deadline) throws InterruptedException {
        EmailOctopusResource resource = config.resources.get(split.resourceIndex);
        if (split.pageCount >= config.maxPages)
            throw resource.failure("exceeded max_pages_per_resource");
        JsonNode root =
                http.request(resource, target(config, resource, split.pageNumber), deadline);
        if (!root.isObject()
                || !root.path("data").isArray()
                || root.hasNonNull("error")
                || root.hasNonNull("code"))
            throw resource.failure("invalid response envelope or provider error");
        JsonNode data = root.path("data");
        if (data.size() > config.pageSize) throw resource.failure("response exceeds page_size");
        boolean more = continuation(resource, split.pageNumber, root.path("paging"));
        List<SeaTunnelRow> rows = new ArrayList<>(data.size());
        for (JsonNode record : data) {
            http.remaining(deadline);
            JsonNode id = record.path("id");
            if (!record.isObject()
                    || !id.isTextual()
                    || id.textValue().isBlank()
                    || id.textValue().length() > 4096) throw resource.failure("invalid native id");
            SeaTunnelRow row =
                    new SeaTunnelRow(
                            new Object[] {resource.key, id.textValue(), record.toString()});
            row.setTableId(TablePath.DEFAULT.getFullName());
            rows.add(row);
        }
        return new Page(List.copyOf(rows), more, digest(root, deadline));
    }

    private boolean continuation(EmailOctopusResource resource, int page, JsonNode paging) {
        if (!paging.isObject() || !paging.has("next"))
            throw resource.failure("missing paging.next");
        JsonNode next = paging.get("next");
        if (next.isNull()) return false;
        if (!next.isTextual() || next.textValue().isBlank() || next.textValue().length() > 16384)
            throw resource.failure("invalid paging.next");
        try {
            URI base = URI.create("https://" + config.host + "/api/1.6/" + resource.key);
            URI link = base.resolve(new URI(next.textValue()));
            if (!"https".equals(link.getScheme())
                    || !config.host.equals(link.getHost())
                    || (link.getPort() != -1 && link.getPort() != 443)
                    || link.getRawUserInfo() != null
                    || link.getRawFragment() != null
                    || !base.getRawPath().equals(link.getRawPath()))
                throw resource.failure("changed pagination scope");
            Map<String, String> query = new HashMap<>();
            String raw = link.getRawQuery();
            if (raw == null) throw resource.failure("missing pagination query");
            for (String pair : raw.split("&", -1)) {
                int equals = pair.indexOf('=');
                if (equals < 1) throw resource.failure("invalid pagination query");
                String key = URLDecoder.decode(pair.substring(0, equals), StandardCharsets.UTF_8),
                        value =
                                URLDecoder.decode(
                                        pair.substring(equals + 1), StandardCharsets.UTF_8);
                if (query.putIfAbsent(key, value) != null)
                    throw resource.failure("duplicate pagination query");
            }
            if (query.size() != 3
                    || !config.apiKey.equals(query.get("api_key"))
                    || !Integer.toString(config.pageSize).equals(query.get("limit"))
                    || !Integer.toString(Math.addExact(page, 1)).equals(query.get("page")))
                throw resource.failure("changed pagination scope");
            return true;
        } catch (URISyntaxException | IllegalArgumentException | ArithmeticException invalid) {
            throw resource.failure("invalid pagination link");
        }
    }

    private String digest(JsonNode root, long deadline) throws InterruptedException {
        MessageDigest hash = EmailOctopusConfig.newDigest();
        try (JsonGenerator generator =
                JSON.getFactory()
                        .createGenerator(
                                new DigestOutputStream(OutputStream.nullOutputStream(), hash))) {
            canonical(generator, root, deadline);
        } catch (IOException failure) {
            throw new EmailOctopusException("cannot fingerprint response");
        }
        return EmailOctopusConfig.encodeDigest(hash.digest());
    }

    private void canonical(JsonGenerator generator, JsonNode node, long deadline)
            throws IOException, InterruptedException {
        http.remaining(deadline);
        if (node.isObject()) {
            List<String> keys = new ArrayList<>(node.size());
            node.fieldNames().forEachRemaining(keys::add);
            keys.sort(Comparator.naturalOrder());
            generator.writeStartObject();
            for (String key : keys) {
                generator.writeFieldName(key);
                canonical(generator, node.get(key), deadline);
            }
            generator.writeEndObject();
        } else if (node.isArray()) {
            generator.writeStartArray();
            for (JsonNode child : node) canonical(generator, child, deadline);
            generator.writeEndArray();
        } else generator.writeTree(node);
    }

    /**
     * Holds all validated rows and checked native continuation for one response.
     *
     * <p>An empty data array can still carry a valid next-page link.
     */
    static final class Page {
        final List<SeaTunnelRow> rows;
        final boolean more;
        final String digest;

        Page(List<SeaTunnelRow> rows, boolean more, String digest) {
            this.rows = rows;
            this.more = more;
            this.digest = digest;
        }
    }
}
