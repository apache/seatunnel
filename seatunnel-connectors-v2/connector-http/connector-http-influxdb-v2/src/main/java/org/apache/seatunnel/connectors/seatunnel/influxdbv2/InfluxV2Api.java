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
package org.apache.seatunnel.connectors.seatunnel.influxdbv2;

import org.apache.seatunnel.shade.com.fasterxml.jackson.core.JsonParser;
import org.apache.seatunnel.shade.com.fasterxml.jackson.databind.DeserializationFeature;
import org.apache.seatunnel.shade.com.fasterxml.jackson.databind.JsonNode;
import org.apache.seatunnel.shade.com.fasterxml.jackson.databind.ObjectMapper;
import org.apache.seatunnel.shade.com.fasterxml.jackson.databind.node.ArrayNode;
import org.apache.seatunnel.shade.com.fasterxml.jackson.databind.node.ObjectNode;

import org.apache.seatunnel.connectors.seatunnel.influxdbv2.InfluxV2Http.Reply;

import java.io.IOException;
import java.net.URLEncoder;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;

/**
 * Uses the native InfluxDB 2.x organization, bucket and data APIs.
 *
 * <p>Bucket creation is optional and its unknown outcome is reconciled before a point write.
 */
final class InfluxV2Api {
    private static final ObjectMapper JSON =
            new ObjectMapper()
                    .enable(JsonParser.Feature.STRICT_DUPLICATE_DETECTION)
                    .enable(DeserializationFeature.FAIL_ON_TRAILING_TOKENS);
    private static final String ORGS = "/api/v2/orgs";
    private static final String BUCKETS = "/api/v2/buckets";

    private final InfluxV2Config config;
    private final InfluxV2Http http;
    private final String writePath;
    // A writer caches only successful verification of its fixed destination.
    private boolean bucketReady;

    InfluxV2Api(InfluxV2Config config, InfluxV2Http http) {
        this.config = config;
        this.http = http;
        String orgQuery =
                config.orgId == null ? "org=" + encode(config.orgName) : "orgID=" + config.orgId;
        writePath =
                "/api/v2/write?"
                        + orgQuery
                        + "&bucket="
                        + encode(config.bucket)
                        + "&precision="
                        + config.precision.wire;
    }

    /**
     * Writes one immutable batch within a deadline shared by bucket checks and data retries.
     *
     * <p>Native HTTP 400 and 422 may report a partial write, so neither is replayed.
     */
    void write(byte[] batch) throws IOException {
        long deadline = http.deadline();
        if (config.createBucket && !bucketReady) {
            ensureBucket(deadline);
            bucketReady = true;
        }
        Reply reply = http.write(writePath, batch, deadline);
        int status = reply.status;
        if (status == 204) {
            return;
        }
        if (status == 400 || status == 422) {
            throw new InfluxV2Exception(
                    "write HTTP "
                            + status
                            + " may have partially applied; reconcile the target bucket");
        }
        if (status == 413) {
            throw new InfluxV2Exception(
                    "write HTTP 413 exceeds the server limit; reduce batch_bytes");
        }
        if (status >= 500 && (status != 503 || reply.retryAfter < 0)
                || status >= 200 && status < 300) {
            throw new InfluxV2Exception(
                    "write HTTP " + status + " left the batch outcome unknown", true);
        }
        throw new InfluxV2Exception("write rejected with HTTP " + status);
    }

    private void ensureBucket(long deadline) throws IOException {
        String org = config.orgId;
        if (org == null) {
            JsonNode organizations =
                    collection(http.get(ORGS + "?org=" + encode(config.orgName), deadline), "orgs");
            if (organizations.size() != 1
                    || !config.orgName.equals(string(organizations.get(0), "name"))) {
                throw new InfluxV2Exception("organization lookup did not return one exact match");
            }
            org = id(organizations.get(0), "organization response");
        }
        String lookup = BUCKETS + "?orgID=" + org + "&name=" + encode(config.bucket);
        if (bucketExists(http.get(lookup, deadline), org)) {
            return;
        }
        ObjectNode desired = JSON.createObjectNode();
        desired.put("orgID", org);
        desired.put("name", config.bucket);
        ArrayNode retention = desired.putArray("retentionRules");
        if (config.retention != 0) {
            retention.addObject().put("type", "expire").put("everySeconds", config.retention);
        }
        Reply created;
        try {
            created = http.create(BUCKETS, JSON.writeValueAsBytes(desired), deadline);
        } catch (InfluxV2Exception failure) {
            if (!failure.unknown) {
                throw failure;
            }
            reconcileCreation(lookup, org, deadline);
            return;
        }
        if (created.status == 201) {
            checkBucket(object(created), org);
            return;
        }
        if (created.status == 409 || created.status == 422 || created.status >= 500) {
            reconcileCreation(lookup, org, deadline);
            return;
        }
        throw new InfluxV2Exception("bucket creation rejected with HTTP " + created.status);
    }

    /**
     * Checks exact identity after a conflict or uncertain creation.
     *
     * <p>Reissuing the creation would introduce another side effect without resolving the first.
     */
    private void reconcileCreation(String lookup, String org, long deadline) throws IOException {
        if (!bucketExists(http.get(lookup, deadline), org)) {
            throw new InfluxV2Exception(
                    "bucket creation was not confirmed; no point data was written", true);
        }
    }

    private boolean bucketExists(Reply reply, String org) throws IOException {
        JsonNode buckets = collection(reply, "buckets");
        if (buckets.size() > 1) {
            throw new InfluxV2Exception("bucket lookup returned more than one match");
        }
        if (buckets.isEmpty()) {
            return false;
        }
        checkBucket(buckets.get(0), org);
        return true;
    }

    private void checkBucket(JsonNode bucket, String org) throws IOException {
        if (!config.bucket.equals(string(bucket, "name"))
                || !org.equalsIgnoreCase(string(bucket, "orgID"))) {
            throw new InfluxV2Exception(
                    "bucket response did not match the configured organization and name");
        }
        id(bucket, "bucket response");
    }

    private static JsonNode collection(Reply reply, String name) throws IOException {
        if (reply.status != 200) {
            throw new InfluxV2Exception(name + " lookup rejected with HTTP " + reply.status);
        }
        JsonNode root = object(reply);
        JsonNode links = root.path("links");
        JsonNode next = links.path("next");
        if (!links.isMissingNode() && !links.isNull() && !links.isObject()
                || !next.isMissingNode()
                        && !next.isNull()
                        && !(next.isTextual() && next.textValue().isEmpty())) {
            throw new InfluxV2Exception(name + " lookup did not yield a complete exact result");
        }
        JsonNode rows = root.path(name);
        if (!rows.isArray()) {
            throw new InfluxV2Exception(name + " lookup response is missing its native collection");
        }
        return rows;
    }

    private static JsonNode object(Reply reply) throws IOException {
        JsonNode parsed;
        try {
            String body =
                    StandardCharsets.UTF_8
                            .newDecoder()
                            .decode(ByteBuffer.wrap(reply.bytes))
                            .toString();
            parsed = JSON.readTree(body);
        } catch (IOException error) {
            throw new InfluxV2Exception("invalid management response JSON");
        }
        if (parsed == null || !parsed.isObject()) {
            throw new InfluxV2Exception("invalid management response JSON object");
        }
        return parsed;
    }

    private static String id(JsonNode node, String label) throws IOException {
        String value = string(node, "id");
        if (!InfluxV2Config.validId(value)) {
            throw new InfluxV2Exception(label + " has an invalid native ID");
        }
        return value;
    }

    private static String string(JsonNode node, String field) {
        return node.path(field).textValue();
    }

    private static String encode(String value) {
        return URLEncoder.encode(value, StandardCharsets.UTF_8)
                .replace("+", "%20")
                .replace("*", "%2A")
                .replace("%7E", "~");
    }
}
