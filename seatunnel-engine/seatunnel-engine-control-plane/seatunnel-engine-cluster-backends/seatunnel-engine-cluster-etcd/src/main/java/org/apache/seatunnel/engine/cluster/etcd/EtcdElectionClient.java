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

package org.apache.seatunnel.engine.cluster.etcd;

import org.apache.seatunnel.shade.com.fasterxml.jackson.databind.JsonNode;
import org.apache.seatunnel.shade.com.fasterxml.jackson.databind.node.ObjectNode;

import org.apache.seatunnel.common.utils.JsonUtils;

import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.net.HttpURLConnection;
import java.net.URI;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Base64;
import java.util.List;

/**
 * Single-threaded client of the etcd v3 JSON gateway, scoped to one election key and cluster ID.
 */
final class EtcdElectionClient {
    private final List<URI> endpoints;
    private final String key;
    private final int timeoutMillis;
    private final Path tokenFile;
    private int endpoint;
    private String clusterId;

    EtcdElectionClient(List<URI> endpoints, String clusterName, int timeoutMillis, Path tokenFile) {
        this.endpoints = endpoints;
        String namespace =
                Base64.getUrlEncoder()
                        .withoutPadding()
                        .encodeToString(clusterName.getBytes(StandardCharsets.UTF_8));
        key = encode("/seatunnel/" + namespace + "/coordinator");
        this.timeoutMillis = timeoutMillis;
        this.tokenFile = tokenFile;
    }

    static String encode(String text) {
        return Base64.getEncoder().encodeToString(text.getBytes(StandardCharsets.UTF_8));
    }

    /** Uses a linearizable read before any write on a newly selected endpoint. */
    JsonNode leader() throws IOException {
        return call("/v3/kv/range", JsonUtils.createObjectNode().put("key", key))
                .path("kvs")
                .path(0);
    }

    Lease grant(int ttl) throws IOException {
        JsonNode reply = call("/v3/lease/grant", JsonUtils.createObjectNode().put("TTL", ttl));
        String id = reply.path("ID").asText();
        long grantedTtl = reply.path("TTL").asLong();
        if (id.isEmpty() || "0".equals(id) || grantedTtl <= 0) {
            throw new IOException("etcd did not grant a live lease");
        }
        return new Lease(id, grantedTtl);
    }

    static final class Lease {
        final String id;
        final long ttlSeconds;

        private Lease(String id, long ttlSeconds) {
            this.id = id;
            this.ttlSeconds = ttlSeconds;
        }
    }

    boolean claim(String value, String lease) throws IOException {
        ObjectNode transaction = JsonUtils.createObjectNode();
        transaction
                .putArray("compare")
                .addObject()
                .put("key", key)
                .put("target", "VERSION")
                .put("result", "EQUAL")
                .put("version", "0");
        transaction
                .putArray("success")
                .addObject()
                .putObject("request_put")
                .put("key", key)
                .put("value", value)
                .put("lease", lease);
        return call("/v3/kv/txn", transaction).path("succeeded").asBoolean();
    }

    long renew(String lease) throws IOException {
        JsonNode reply = call("/v3/lease/keepalive", JsonUtils.createObjectNode().put("ID", lease));
        return lease.equals(reply.path("ID").asText()) ? reply.path("TTL").asLong() : 0;
    }

    void revoke(String lease) throws IOException {
        call("/v3/lease/revoke", JsonUtils.createObjectNode().put("ID", lease));
    }

    void nextEndpoint() {
        endpoint = (endpoint + 1) % endpoints.size();
    }

    private JsonNode call(String path, ObjectNode body) throws IOException {
        HttpURLConnection connection =
                (HttpURLConnection) endpoints.get(endpoint).resolve(path).toURL().openConnection();
        try {
            connection.setInstanceFollowRedirects(false);
            connection.setConnectTimeout(timeoutMillis);
            connection.setReadTimeout(timeoutMillis);
            connection.setRequestMethod("POST");
            connection.setDoOutput(true);
            connection.setRequestProperty("Content-Type", "application/json");
            if (tokenFile != null) {
                String token = Files.readString(tokenFile, StandardCharsets.UTF_8).trim();
                if (token.isEmpty() || token.chars().anyMatch(c -> c <= 32 || c >= 127)) {
                    throw new IOException("Invalid etcd authentication token file");
                }
                connection.setRequestProperty("Authorization", token);
            }
            byte[] request = body.toString().getBytes(StandardCharsets.UTF_8);
            connection.setFixedLengthStreamingMode(request.length);
            try (OutputStream output = connection.getOutputStream()) {
                output.write(request);
            }
            int status = connection.getResponseCode();
            if (status != HttpURLConnection.HTTP_OK) {
                throw new IOException("etcd " + path + " returned HTTP " + status);
            }
            JsonNode response;
            try (InputStream input = connection.getInputStream()) {
                response = JsonUtils.readTree(input);
            }
            if (response != null && response.has("result")) {
                // One keepalive request yields one reply on the JSON gateway's streaming endpoint.
                response = response.get("result");
            }
            String observed =
                    response == null ? "" : response.path("header").path("cluster_id").asText();
            if (observed.isEmpty() || clusterId != null && !clusterId.equals(observed)) {
                throw new IOException("etcd response is missing the expected cluster identity");
            }
            clusterId = observed;
            return response;
        } finally {
            connection.disconnect();
        }
    }
}
