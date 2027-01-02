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
package org.apache.seatunnel.connectors.seatunnel.databrickslakehouse;

import org.apache.seatunnel.shade.com.fasterxml.jackson.core.JsonFactory;
import org.apache.seatunnel.shade.com.fasterxml.jackson.core.JsonParser;
import org.apache.seatunnel.shade.com.fasterxml.jackson.core.StreamReadConstraints;
import org.apache.seatunnel.shade.com.fasterxml.jackson.databind.DeserializationFeature;
import org.apache.seatunnel.shade.com.fasterxml.jackson.databind.JsonNode;
import org.apache.seatunnel.shade.com.fasterxml.jackson.databind.ObjectMapper;

import org.apache.seatunnel.connectors.seatunnel.databrickslakehouse.LakehouseHttp.Reply;

import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.util.Arrays;

/**
 * Implements Unity Catalog Files and SQL Statement Execution on one workspace origin.
 *
 * <p>Data, journal and SQL calls never follow paths returned by the service.
 */
final class LakehouseApi implements AutoCloseable {
    private static final String SQL = "/api/2.0/sql/statements";
    private static final String JSON = "application/json";
    private static final String BINARY = "application/octet-stream";
    private static final int SQL_REPLY_BYTES = 256 * 1024;
    private static final ObjectMapper MAPPER =
            new ObjectMapper(
                            new JsonFactory()
                                    .enable(JsonParser.Feature.STRICT_DUPLICATE_DETECTION)
                                    .setStreamReadConstraints(
                                            StreamReadConstraints.builder()
                                                    .maxNestingDepth(32)
                                                    .maxStringLength(SQL_REPLY_BYTES)
                                                    .build()))
                    .enable(DeserializationFeature.FAIL_ON_TRAILING_TOKENS);

    private final LakehouseConfig config;
    private final LakehouseHttp http;

    LakehouseApi(LakehouseConfig config) {
        this.config = config;
        http = new LakehouseHttp(config);
    }

    long deadline() {
        return http.deadline(config.statementTimeout);
    }

    /**
     * Writes a file without replacing any earlier version.
     *
     * <p>A collision is acceptable only when the existing workspace bytes are identical.
     */
    boolean putFile(String name, byte[] bytes, long deadline) throws IOException {
        String path = file(name);
        Reply response =
                http.request("PUT", path + "?overwrite=false", BINARY, bytes, true, 0, deadline);
        if (response.status == 204) {
            return true;
        }
        if (response.status == 409 || response.status == 400) {
            byte[] existing = getFile(name, bytes.length, deadline);
            if (existing != null) {
                if (!Arrays.equals(existing, bytes)) {
                    throw new LakehouseException(
                            "remote staged file or journal already exists with different content");
                }
                return false;
            }
        }
        throw status("stage upload", response.status);
    }

    byte[] getFile(String name, int limit, long deadline) throws IOException {
        Reply reply = http.request("GET", file(name), null, null, true, limit, deadline);
        if (reply.status == 404) {
            return null;
        }
        if (reply.status != 200) {
            throw status("stage lookup", reply.status);
        }
        return reply.bytes;
    }

    void deleteFile(String name, long deadline) throws IOException {
        Reply reply = http.request("DELETE", file(name), null, null, true, 0, deadline);
        if (reply.status != 204 && reply.status != 404) {
            throw status("committed stage cleanup", reply.status);
        }
    }

    private String file(String name) throws LakehouseException {
        if (name == null || !name.matches("[A-Za-z0-9_-]{1,190}\\.(json|intent|statement|done)")) {
            throw new LakehouseException("invalid owned stage file identity");
        }
        return "/api/2.0/fs/files" + config.directory + "/" + name;
    }

    /**
     * Submits SQL exactly once per invocation and returns its confirmed statement identifier.
     *
     * <p>A transport failure leaves submission unknown. The caller controls reconciliation.
     */
    Statement submit(String sql, long deadline) throws IOException {
        byte[] request =
                MAPPER.createObjectNode()
                        .put("warehouse_id", config.warehouse)
                        .put("statement", sql)
                        .put("wait_timeout", "0s")
                        .put("disposition", "INLINE")
                        .put("format", "JSON_ARRAY")
                        .toString()
                        .getBytes(StandardCharsets.UTF_8);
        if (request.length > SQL_REPLY_BYTES) {
            throw new LakehouseException("generated SQL exceeds the workspace request budget");
        }
        Reply reply = http.request("POST", SQL, JSON, request, false, SQL_REPLY_BYTES, deadline);
        if (reply.status != 200) {
            throw status("SQL submission", reply.status);
        }
        return statement(reply.bytes, null);
    }

    Statement poll(String id, long deadline) throws IOException {
        if (!validStatementId(id)) {
            throw new LakehouseException("invalid saved SQL statement ID");
        }
        Reply reply =
                http.request("GET", SQL + "/" + id, null, null, true, SQL_REPLY_BYTES, deadline);
        if (reply.status == 404) {
            throw new LakehouseException(
                    "SQL statement " + id + " is unavailable (HTTP 404); reconcile before replay");
        }
        if (reply.status != 200) {
            throw status("SQL statement status", reply.status);
        }
        return statement(reply.bytes, id);
    }

    /**
     * Polls a known statement until the workspace confirms a terminal outcome.
     *
     * <p>A closed successful statement remains a valid commit acknowledgement.
     */
    void await(Statement current, long deadline) throws IOException {
        while ("PENDING".equals(current.state) || "RUNNING".equals(current.state)) {
            http.pause(config.pollInterval, deadline);
            current = poll(current.id, deadline);
        }
        if ("CLOSED".equals(current.state) || "SUCCEEDED".equals(current.state)) {
            return;
        }
        throw new LakehouseException(
                "SQL statement "
                        + current.state
                        + (current.error == null ? "" : " (" + current.error + ")"));
    }

    /**
     * Asks the workspace to cancel a known, owned statement.
     *
     * <p>A cancellation response is not used as proof that the warehouse rolled back.
     */
    void cancel(String id) {
        if (!validStatementId(id)) {
            return;
        }
        try {
            http.request(
                    "POST",
                    SQL + "/" + id + "/cancel",
                    JSON,
                    new byte[0],
                    false,
                    0,
                    http.deadline(Math.min(config.requestTimeout, 3000)));
        } catch (IOException ignored) {
            // Durable status is reconciled by statement ID when a job resumes.
        }
    }

    private static Statement statement(byte[] bytes, String expected) throws LakehouseException {
        JsonNode response;
        try {
            String decoded =
                    StandardCharsets.UTF_8.newDecoder().decode(ByteBuffer.wrap(bytes)).toString();
            response = MAPPER.readTree(decoded);
        } catch (IOException ex) {
            throw new LakehouseException("invalid workspace SQL response");
        }
        if (response == null || !response.isObject()) {
            throw new LakehouseException("invalid workspace SQL response");
        }
        String id = response.path("statement_id").textValue();
        String state = response.path("status").path("state").textValue();
        if (!validStatementId(id)
                || expected != null && !expected.equals(id)
                || !validState(state)) {
            throw new LakehouseException("invalid workspace SQL statement identity or state");
        }
        String error = response.path("status").path("error").path("error_code").textValue();
        if (error != null && !error.matches("[A-Z0-9_]{1,64}")) {
            error = null;
        }
        return new Statement(id, state, error);
    }

    private static boolean validState(String state) {
        return "PENDING".equals(state)
                || "RUNNING".equals(state)
                || "FAILED".equals(state)
                || "CANCELED".equals(state)
                || "CLOSED".equals(state)
                || "SUCCEEDED".equals(state);
    }

    static boolean validStatementId(String id) {
        return id != null && id.matches("[A-Za-z0-9][A-Za-z0-9-]{0,79}");
    }

    private static LakehouseException status(String operation, int code) {
        return new LakehouseException(operation + " failed with HTTP " + code);
    }

    @Override
    public void close() {
        http.close();
    }

    /**
     * Holds provider identifiers and states suitable for resumable polling.
     *
     * <p>Provider error descriptions and result data do not enter the committer.
     */
    static final class Statement {
        final String id;
        final String state;
        final String error;

        Statement(String id, String state, String error) {
            this.id = id;
            this.state = state;
            this.error = error;
        }

        boolean inProgress() {
            return "PENDING".equals(state) || "RUNNING".equals(state);
        }
    }
}
