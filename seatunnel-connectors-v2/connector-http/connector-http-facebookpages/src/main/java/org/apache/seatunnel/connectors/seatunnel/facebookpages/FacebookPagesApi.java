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
package org.apache.seatunnel.connectors.seatunnel.facebookpages;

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
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.TreeMap;

/**
 * Traverses independent native edges and validates untrusted pagination before any output.
 *
 * <p>Only reconstructed fixed-origin requests are issued; returned credential-bearing URLs are not
 * followed.
 */
final class FacebookPagesApi {
    private static final ObjectMapper JSON = new ObjectMapper();
    private final FacebookPagesConfig config;
    private final FacebookPagesHttp http;

    FacebookPagesApi(FacebookPagesConfig config, FacebookPagesHttp http) {
        this.config = config;
        this.http = http;
    }

    static String path(FacebookPagesConfig c, FacebookPagesSplit s) {
        FacebookPagesResource r = c.scanResources.get(s.resourceIndex);
        String id = r.parent() == null ? c.pageId : s.parent(c);
        return "/" + c.version + "/" + id + (r.edge.isEmpty() ? "" : "/" + r.edge);
    }

    static Map<String, String> query(FacebookPagesConfig c, FacebookPagesSplit s) {
        FacebookPagesResource r = c.scanResources.get(s.resourceIndex);
        Map<String, String> q = new LinkedHashMap<>();
        if (r == FacebookPagesResource.PAGE) q.put("fields", String.join(",", c.pageFields));
        else {
            q.put("limit", Integer.toString(c.pageSize));
            if (r.hidden) q.put("fields", "id");
            if (r == FacebookPagesResource.POST) {
                q.put("fields", String.join(",", c.postFields));
                if (c.postStart != null) {
                    q.put("since", Long.toString(c.postStart.getEpochSecond()));
                    q.put("until", Long.toString(s.upper.getEpochSecond()));
                }
            }
            if (r == FacebookPagesResource.PAGE_INSIGHTS) {
                q.put("metric", String.join(",", c.pageMetrics));
                if (c.period != null) q.put("period", c.period);
                if (c.start != null) {
                    q.put("since", Long.toString(s.windowStart(c).getEpochSecond()));
                    q.put("until", Long.toString(s.windowEnd(c).getEpochSecond()));
                }
            }
            if (r == FacebookPagesResource.POST_INSIGHTS)
                q.put("metric", String.join(",", c.postMetrics));
            if (r == FacebookPagesResource.VIDEO_INSIGHTS)
                q.put("metric", String.join(",", c.videoMetrics));
            if (r == FacebookPagesResource.REEL_INSIGHTS)
                q.put("metric", String.join(",", c.reelMetrics));
            if (r == FacebookPagesResource.COMMENT) {
                q.put("filter", "stream");
                q.put(
                        "fields",
                        "id,message,created_time,from,like_count,comment_count,parent,is_hidden,is_private,can_comment,user_likes,permalink_url,attachment");
            }
            if (r == FacebookPagesResource.RATING)
                q.put(
                        "fields",
                        "created_time,has_rating,has_review,rating,recommendation_type,review_text,reviewer");
        }
        return q;
    }

    static String target(FacebookPagesConfig c, FacebookPagesSplit s) {
        Map<String, String> q = query(c, s);
        q.putAll(s.navigation);
        return path(c, s) + encode(q);
    }

    static String encode(Map<String, String> query) {
        StringBuilder out = new StringBuilder();
        new TreeMap<>(query)
                .forEach(
                        (key, value) ->
                                out.append(out.length() == 0 ? '?' : '&')
                                        .append(URLEncoder.encode(key, StandardCharsets.UTF_8))
                                        .append('=')
                                        .append(URLEncoder.encode(value, StandardCharsets.UTF_8)));
        return out.toString();
    }

    static String navigationHash(Map<String, String> navigation) {
        return FacebookPagesConfig.encodeDigest(
                FacebookPagesConfig.newDigest()
                        .digest(
                                new TreeMap<>(navigation)
                                        .toString()
                                        .getBytes(StandardCharsets.UTF_8)));
    }
    /**
     * Checks native navigation keys and prevents explicit time windows from expanding on restore.
     *
     * <p>Tokens remain opaque ASCII values and never become paths or credential parameters.
     */
    static void validateNavigation(
            FacebookPagesConfig c, FacebookPagesSplit s, Map<String, String> nav) {
        if (nav.isEmpty()) return;
        if (!Set.of("after", "since", "until").containsAll(nav.keySet())
                || nav.containsKey("after") && nav.size() != 1
                || !nav.containsKey("after")
                        && !nav.containsKey("until")
                        && !nav.containsKey("since"))
            throw FacebookPagesConfig.invalid("checkpoint navigation keys");
        if (c.scanResources.get(s.resourceIndex).key.endsWith("_insights")
                && !nav.containsKey("after"))
            throw FacebookPagesConfig.invalid("checkpoint insight time-window navigation");
        Map<String, String> fixed = query(c, s);
        for (Map.Entry<String, String> item : nav.entrySet()) {
            String value = item.getValue();
            if (item.getKey().equals("after")) {
                if (value == null || value.length() > 4096 || !value.matches("[!-~]+"))
                    throw FacebookPagesConfig.invalid("checkpoint cursor");
            } else {
                if (value == null || !value.matches("[0-9]{1,12}"))
                    throw FacebookPagesConfig.invalid("checkpoint time navigation");
                long seconds = Long.parseLong(value);
                if (seconds > 253402300799L
                        || fixed.containsKey("since")
                                && seconds < Long.parseLong(fixed.get("since"))
                        || fixed.containsKey("until")
                                && seconds > Long.parseLong(fixed.get("until")))
                    throw FacebookPagesConfig.invalid("checkpoint time navigation outside window");
            }
        }
        if (nav.containsKey("since")
                && nav.containsKey("until")
                && Long.parseLong(nav.get("since")) >= Long.parseLong(nav.get("until")))
            throw FacebookPagesConfig.invalid("checkpoint time navigation range");
    }

    private Map<String, String> next(FacebookPagesSplit split, JsonNode root) {
        JsonNode paging = root.path("paging");
        if (paging.isMissingNode()
                || paging.isNull()
                || paging.isTextual() && paging.textValue().isEmpty()) return Map.of();
        if (!paging.isObject()) throw new FacebookPagesException("invalid native paging");
        JsonNode link = paging.path("next");
        if (link.isMissingNode() || link.isNull() || link.isTextual() && link.textValue().isEmpty())
            return Map.of();
        if (!link.isTextual() || link.textValue().length() > 16384)
            throw new FacebookPagesException("invalid native next link");
        try {
            URI uri = new URI(link.textValue());
            if (!"https".equalsIgnoreCase(uri.getScheme())
                    || !config.host.equalsIgnoreCase(uri.getHost())
                    || uri.getRawUserInfo() != null
                    || uri.getPort() != -1 && uri.getPort() != 443
                    || uri.getRawFragment() != null
                    || !path(config, split).equals(uri.getRawPath()))
                throw new FacebookPagesException("native pagination origin or path changed");
            Map<String, String> params = new HashMap<>();
            if (uri.getRawQuery() != null)
                for (String pair : uri.getRawQuery().split("&")) {
                    String[] parts = pair.split("=", 2);
                    String key = URLDecoder.decode(parts[0], StandardCharsets.UTF_8),
                            value =
                                    parts.length == 2
                                            ? URLDecoder.decode(parts[1], StandardCharsets.UTF_8)
                                            : "";
                    if (params.put(key, value) != null)
                        throw new FacebookPagesException("duplicate native pagination parameter");
                }
            Map<String, String> fixed = query(config, split);
            boolean insightWindow =
                    config.scanResources.get(split.resourceIndex).key.endsWith("_insights");
            for (Map.Entry<String, String> entry : params.entrySet()) {
                String key = entry.getKey();
                if (Set.of(
                                "access_token",
                                "appsecret_proof",
                                "after",
                                "since",
                                "until",
                                "pretty",
                                "format")
                        .contains(key)) continue;
                if (key.equals("period") && insightWindow && !fixed.containsKey(key)) continue;
                if (!fixed.containsKey(key) || !fixed.get(key).equals(entry.getValue()))
                    throw new FacebookPagesException("native pagination changed fixed query");
            }
            for (String key : List.of("fields", "metric", "period", "limit"))
                if (params.containsKey(key)
                        && !(key.equals("period") && insightWindow && !fixed.containsKey(key))
                        && !params.get(key).equals(fixed.get(key)))
                    throw new FacebookPagesException("native pagination changed fixed query");
            Map<String, String> navigation = new HashMap<>();
            JsonNode after = paging.path("cursors").path("after");
            if (after.isTextual() && !after.textValue().isEmpty()) {
                if (params.containsKey("after") && !params.get("after").equals(after.textValue()))
                    throw new FacebookPagesException("inconsistent native cursor");
                navigation.put("after", after.textValue());
            } else if (params.containsKey("after")) navigation.put("after", params.get("after"));
            else {
                if (params.containsKey("since")) navigation.put("since", params.get("since"));
                if (params.containsKey("until")) navigation.put("until", params.get("until"));
            }
            if (navigation.isEmpty())
                throw new FacebookPagesException("native next link lacks supported navigation");
            if (insightWindow && !navigation.containsKey("after")) {
                // Time-style Insights links navigate adjacent date windows, not more nodes in this
                // window.
                // Explicit Page Insights windows advance locally; default reads retain Meta's
                // default window.
                for (String value : navigation.values())
                    if (value == null
                            || !value.matches("[0-9]{1,12}")
                            || Long.parseLong(value) > 253402300799L)
                        throw new FacebookPagesException("invalid native insight time link");
                if (navigation.containsKey("since")
                        && navigation.containsKey("until")
                        && Long.parseLong(navigation.get("since"))
                                >= Long.parseLong(navigation.get("until")))
                    throw new FacebookPagesException("invalid native insight time range");
                return Map.of();
            }
            validateNavigation(config, split, navigation);
            String hash = navigationHash(navigation);
            if (navigation.equals(split.navigation) || split.seen.contains(hash))
                throw new FacebookPagesException("native pagination cycle");
            return Map.copyOf(navigation);
        } catch (URISyntaxException | IllegalArgumentException invalid) {
            throw new FacebookPagesException("invalid native pagination scope");
        }
    }
    /**
     * Validates a whole native response before publishing records or discovered IDs.
     *
     * <p>Native list/cursor continuation remains independent of the number of returned rows.
     */
    Page read(FacebookPagesSplit split, long deadline) throws InterruptedException {
        FacebookPagesResource r = config.scanResources.get(split.resourceIndex);
        if (split.pageCount >= config.maxPages) throw r.failure("exceeded max_pages_per_resource");
        JsonNode root = http.request(r, target(config, split), deadline);
        if (!root.isObject() || root.hasNonNull("error"))
            throw r.failure("invalid native response");
        List<JsonNode> records = new ArrayList<>();
        Map<String, String> next = Map.of();
        if (r == FacebookPagesResource.PAGE) records.add(root);
        else {
            JsonNode array = root.path("data");
            if (!array.isArray()) throw r.failure("invalid native data array");
            array.forEach(records::add);
            next = next(split, root);
        }
        if (records.size() > config.maxRows) throw r.failure("exceeded max_rows_per_response");
        if (!next.isEmpty() && split.pageCount + 1 >= config.maxPages)
            throw r.failure("exceeded max_pages_per_resource before continuation");
        Map<String, List<String>> parents = split.copyParents();
        LinkedHashSet<String> found = new LinkedHashSet<>(parents.getOrDefault(r.key, List.of()));
        List<SeaTunnelRow> rows = new ArrayList<>(records.size());
        for (JsonNode record : records) {
            http.remaining(deadline);
            if (!record.isObject()) throw r.failure("non-object native record");
            String id = null;
            if (r != FacebookPagesResource.RATING) {
                JsonNode value = record.path("id");
                if (!value.isTextual()
                        || value.textValue().isEmpty()
                        || value.textValue().length() > 4096)
                    throw r.failure("missing or invalid native text id");
                id = value.textValue();
            }
            if (r.hidden) {
                try {
                    found.add(FacebookPagesConfig.id(id));
                } catch (IllegalArgumentException bad) {
                    throw r.failure("invalid discovered parent id");
                }
            } else {
                if (r == FacebookPagesResource.PAGE
                        && config.pageId.matches("[0-9]+")
                        && !config.pageId.equals(id))
                    throw r.failure("native Page identity changed");
                boolean window = r == FacebookPagesResource.PAGE_INSIGHTS && config.start != null;
                SeaTunnelRow row =
                        new SeaTunnelRow(
                                new Object[] {
                                    r.key,
                                    config.pageId,
                                    split.parent(config),
                                    id,
                                    window ? split.windowStart(config).toString() : null,
                                    window ? split.windowEnd(config).toString() : null,
                                    record.toString()
                                });
                row.setTableId(TablePath.DEFAULT.getFullName());
                rows.add(row);
            }
        }
        if (r.hidden) parents.put(r.key, List.copyOf(found));
        if (parents.values().stream().mapToLong(List::size).sum() > config.maxParents)
            throw r.failure("exceeded max_parents");
        return new Page(List.copyOf(rows), next, digest(root, deadline), parents);
    }

    private String digest(JsonNode root, long deadline) throws InterruptedException {
        MessageDigest hash = FacebookPagesConfig.newDigest();
        try (JsonGenerator generator =
                JSON.getFactory()
                        .createGenerator(
                                new DigestOutputStream(OutputStream.nullOutputStream(), hash))) {
            canonical(generator, root, deadline);
        } catch (IOException failure) {
            throw new FacebookPagesException("cannot fingerprint response");
        }
        return FacebookPagesConfig.encodeDigest(hash.digest());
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
     * Carries complete validated output, safe next navigation and discovered lists for page commit.
     *
     * <p>The complete canonical response digest protects partial output before suffix replay.
     */
    static final class Page {
        final List<SeaTunnelRow> rows;
        final boolean more;
        final Map<String, String> next;
        final String digest;
        final Map<String, List<String>> parents;

        Page(
                List<SeaTunnelRow> rows,
                Map<String, String> next,
                String digest,
                Map<String, List<String>> parents) {
            this.rows = rows;
            this.next = next;
            this.more = !next.isEmpty();
            this.digest = digest;
            this.parents = parents;
        }
    }
}
