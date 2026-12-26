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
package org.apache.seatunnel.e2e.connector.databrickslakehouse;

import org.apache.seatunnel.shade.com.fasterxml.jackson.databind.DeserializationFeature;
import org.apache.seatunnel.shade.com.fasterxml.jackson.databind.JsonNode;
import org.apache.seatunnel.shade.com.fasterxml.jackson.databind.ObjectMapper;
import org.apache.seatunnel.shade.com.fasterxml.jackson.databind.node.ArrayNode;
import org.apache.seatunnel.shade.com.fasterxml.jackson.databind.node.JsonNodeFactory;
import org.apache.seatunnel.shade.com.fasterxml.jackson.databind.node.ObjectNode;

import com.sun.net.httpserver.HttpExchange;
import com.sun.net.httpserver.HttpsConfigurator;
import com.sun.net.httpserver.HttpsServer;

import javax.net.ssl.KeyManagerFactory;
import javax.net.ssl.SSLContext;

import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.net.InetSocketAddress;
import java.net.URLDecoder;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;
import java.security.KeyStore;
import java.util.ArrayList;
import java.util.Base64;
import java.util.HashMap;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

/**
 * Models the native workspace Files and Statement Execution contracts over independent Java TLS.
 *
 * <p>The production hostname resolves to this loopback peer only in the owned engine container. The
 * peer checks staged bytes, Delta operation clauses and durable journal ordering without loading
 * production connector classes. It does not execute a cloud Spark SQL engine.
 */
public final class LakehousePeer {
    static final String HOST = "fixture.cloud.databricks.com";
    static final String SECRET = "synthetic-lakehouse-token+/=";
    static final String PASSWORD = "test-only-lakehouse-keystore-password";
    private static final ObjectMapper JSON =
            new ObjectMapper()
                    .enable(DeserializationFeature.USE_BIG_DECIMAL_FOR_FLOATS)
                    .setNodeFactory(JsonNodeFactory.withExactBigDecimals(true));
    private final Path directory;
    private static final String PREFIX = "/api/2.0/fs/files/Volumes/demo/sales/incoming/";
    private static final String SQL_PATH = "/api/2.0/sql/statements";
    private final Map<String, byte[]> files = new HashMap<>();
    private final Map<String, ObjectNode> statements = new LinkedHashMap<>();
    private final Set<String> copied = new HashSet<>();
    private final List<JsonNode> table = new ArrayList<>();
    private final Map<String, Integer> polls = new HashMap<>();
    private int nextStatement, getFailures;
    private String scenario;

    private LakehousePeer(Path directory) {
        this.directory = directory;
    }

    /**
     * Starts a container-local HTTPS peer and stops when its owner writes a shutdown marker.
     *
     * <p>The test CA is passed explicitly to the source and never changes the machine trust store.
     */
    public static void main(String[] args) throws Exception {
        LakehousePeer peer = new LakehousePeer(Path.of(args[0]));
        ExecutorService threads = Executors.newCachedThreadPool();
        String selected = "trusted";
        HttpsServer server = peer.start(selected, threads);
        try {
            Files.writeString(peer.directory.resolve("ready"), "ready");
            while (!Files.exists(peer.directory.resolve("stop"))) {
                Path selection = peer.directory.resolve("identity");
                String desired =
                        Files.exists(selection) ? Files.readString(selection).trim() : "trusted";
                if (!selected.equals(desired)) {
                    server.stop(0);
                    server = peer.start(desired, threads);
                    selected = desired;
                    Files.writeString(peer.directory.resolve("identity-ready"), selected);
                }
                Thread.sleep(25L);
            }
        } finally {
            server.stop(0);
            threads.shutdownNow();
        }
    }

    private HttpsServer start(String identity, ExecutorService threads) throws Exception {
        if (!identity.equals("trusted") && !identity.equals("wrong-name")) {
            throw new IllegalArgumentException("Unknown owned peer certificate");
        }
        KeyStore keys = KeyStore.getInstance("PKCS12");
        try (InputStream input = Files.newInputStream(directory.resolve(identity + ".p12"))) {
            keys.load(input, PASSWORD.toCharArray());
        }
        KeyManagerFactory manager =
                KeyManagerFactory.getInstance(KeyManagerFactory.getDefaultAlgorithm());
        manager.init(keys, PASSWORD.toCharArray());
        SSLContext tls = SSLContext.getInstance("TLS");
        tls.init(manager.getKeyManagers(), null, null);
        HttpsServer server = HttpsServer.create(new InetSocketAddress("127.0.0.1", 443), 0);
        server.setHttpsConfigurator(new HttpsConfigurator(tls));
        server.setExecutor(threads);
        server.createContext("/", this::handle);
        server.start();
        return server;
    }

    private synchronized void handle(HttpExchange exchange) throws IOException {
        String name = Files.readString(directory.resolve("active")).trim();
        try {
            JsonNode control = JSON.readTree(Files.readString(directory.resolve(name + ".json")));
            if (!name.equals(scenario)) {
                scenario = name;
                getFailures = 0;
                if (!control.path("preserve_workspace").asBoolean(false)) {
                    files.clear();
                    statements.clear();
                    copied.clear();
                    table.clear();
                    polls.clear();
                    nextStatement = 0;
                    control.path("seed").forEach(table::add);
                }
            }
            byte[] request = exchange.getRequestBody().readNBytes(8 * 1024 * 1024 + 1);
            require(request.length <= 8 * 1024 * 1024, "request budget");
            require(
                    HOST.equals(exchange.getRequestHeaders().getFirst("Host"))
                            && ("Bearer " + SECRET)
                                    .equals(exchange.getRequestHeaders().getFirst("Authorization"))
                            && !exchange.getRequestHeaders().containsKey("Cookie")
                            && !exchange.getRequestHeaders().containsKey("x-api-key"),
                    "workspace authentication and origin");
            String method = exchange.getRequestMethod(),
                    path = exchange.getRequestURI().getRawPath();
            ObjectNode event =
                    JSON.createObjectNode()
                            .put("method", method)
                            .put("path", path)
                            .put("time", System.currentTimeMillis());
            append(name, ".requests", event.toString());
            if (control.path("redirect").asBoolean(false)) {
                exchange.getResponseHeaders()
                        .set("Location", "https://lakehouse-trap.invalid/private");
                reply(exchange, 302, new byte[0]);
                return;
            }
            if (control.has("http_status")) {
                if (control.has("retry_after"))
                    exchange.getResponseHeaders()
                            .set("Retry-After", control.path("retry_after").asText());
                reply(
                        exchange,
                        control.path("http_status").asInt(),
                        "private-provider-message".getBytes(StandardCharsets.UTF_8));
                return;
            }
            if (path.startsWith(PREFIX)) {
                String file = path.substring(PREFIX.length());
                require(
                        file.matches("[A-Za-z0-9_-]{1,190}\\.(json|intent|statement|done)"),
                        "owned file name");
                if (method.equals("PUT")) {
                    require(
                            query(exchange.getRequestURI().getRawQuery())
                                    .equals(Map.of("overwrite", "false")),
                            "immutable PUT");
                    require(
                            "application/octet-stream"
                                    .equals(exchange.getRequestHeaders().getFirst("Content-Type")),
                            "binary upload");
                    if (control.path("fail_put_suffix")
                            .asText("!")
                            .equals(file.substring(file.lastIndexOf('.')))) {
                        reply(exchange, 503, new byte[0]);
                        return;
                    }
                    if (files.containsKey(file)) {
                        if (control.path("corrupt_collision").asBoolean(false))
                            files.put(
                                    file,
                                    "different remote bytes".getBytes(StandardCharsets.UTF_8));
                        reply(exchange, 409, new byte[0]);
                        return;
                    }
                    if (control.path("inject_collision").asBoolean(false)
                            && file.endsWith(".json")) {
                        files.put(
                                file,
                                control.path("corrupt_collision").asBoolean(false)
                                        ? "different remote bytes".getBytes(StandardCharsets.UTF_8)
                                        : request);
                        reply(exchange, 409, new byte[0]);
                        snapshot(name);
                        return;
                    }
                    validateFile(file, request);
                    files.put(file, request);
                    if (file.endsWith(".json")) {
                        Files.write(directory.resolve(name + "-data-" + file), request);
                        for (String line : new String(request, StandardCharsets.UTF_8).split("\\R"))
                            append(name, ".frames", line);
                    }
                    reply(exchange, 204, new byte[0]);
                } else if (method.equals("GET")) {
                    require(
                            request.length == 0 && exchange.getRequestURI().getRawQuery() == null,
                            "read-only file lookup");
                    if (getFailures < control.path("transient_gets").asInt()) {
                        ++getFailures;
                        exchange.getResponseHeaders().set("Retry-After", "0");
                        reply(exchange, 503, new byte[0]);
                        return;
                    }
                    byte[] data = files.get(file);
                    reply(exchange, data == null ? 404 : 200, data == null ? new byte[0] : data);
                } else if (method.equals("DELETE")) {
                    require(
                            file.endsWith(".json")
                                    && request.length == 0
                                    && files.containsKey(stem(file) + ".done"),
                            "cleanup follows durable done marker");
                    byte[] removed = files.remove(file);
                    reply(exchange, removed == null ? 404 : 204, new byte[0]);
                } else throw new IllegalArgumentException("unsupported file method");
                snapshot(name);
                return;
            }
            require(exchange.getRequestURI().getRawQuery() == null, "SQL has no query");
            if (path.equals(SQL_PATH) && method.equals("POST")) {
                JsonNode submitted = JSON.readTree(request);
                require(
                        submitted.isObject()
                                && submitted.size() == 5
                                && "warehouse-fixture"
                                        .equals(submitted.path("warehouse_id").asText())
                                && "0s".equals(submitted.path("wait_timeout").asText())
                                && "INLINE".equals(submitted.path("disposition").asText())
                                && "JSON_ARRAY".equals(submitted.path("format").asText()),
                        "native SQL submission fields");
                String sql = submitted.path("statement").asText();
                validateSql(sql);
                append(name, ".sql", submitted.toString());
                if (control.has("submit_status")) {
                    reply(exchange, control.path("submit_status").asInt(), new byte[0]);
                    return;
                }
                String id = "statement-" + (++nextStatement);
                String state = control.path("initial_state").asText("SUCCEEDED");
                ObjectNode statement =
                        JSON.createObjectNode()
                                .put("statement_id", id)
                                .put("sql", sql)
                                .put("state", state)
                                .put("applied", false);
                statements.put(id, statement);
                if (successState(state)) apply(statement, control);
                snapshot(name);
                if (control.path("drop_submit").asBoolean(false)) {
                    exchange.close();
                    return;
                }
                if (control.has("raw_submit_response")) {
                    reply(
                            exchange,
                            200,
                            control.path("raw_submit_response")
                                    .asText()
                                    .getBytes(StandardCharsets.UTF_8));
                    return;
                }
                replyStatement(exchange, statement, control, name);
                return;
            }
            if (path.startsWith(SQL_PATH + "/")) {
                String rest = path.substring(SQL_PATH.length() + 1);
                if (rest.endsWith("/cancel")) {
                    String id = rest.substring(0, rest.length() - 7);
                    require(
                            method.equals("POST") && statements.containsKey(id),
                            "cancel known owned statement only");
                    statements.get(id).put("state", "CANCELED");
                    reply(exchange, 200, "{}".getBytes(StandardCharsets.UTF_8));
                    snapshot(name);
                    return;
                }
                require(
                        method.equals("GET") && request.length == 0 && statements.containsKey(rest),
                        "poll known owned statement");
                ObjectNode statement = statements.get(rest);
                if (control.path("missing_statements").asBoolean(false)) {
                    reply(exchange, 404, new byte[0]);
                    snapshot(name);
                    return;
                }
                if (control.path("invalid_poll_json").asBoolean(false)) {
                    reply(exchange, 200, "{invalid".getBytes(StandardCharsets.UTF_8));
                    snapshot(name);
                    return;
                }
                JsonNode states = control.path("poll_states");
                if (states.isArray() && !states.isEmpty()) {
                    int at = polls.merge(rest, 1, Integer::sum) - 1;
                    statement.put("state", states.get(Math.min(at, states.size() - 1)).asText());
                }
                if (successState(statement.path("state").asText())) apply(statement, control);
                snapshot(name);
                replyStatement(exchange, statement, control, name);
                return;
            }
            throw new IllegalArgumentException("unexpected workspace route");
        } catch (IllegalArgumentException invalid) {
            reject(exchange, name, invalid.getMessage());
        } finally {
            exchange.close();
        }
    }

    private void validateFile(String file, byte[] bytes) throws IOException {
        if (file.endsWith(".json")) {
            String text =
                    StandardCharsets.UTF_8.newDecoder().decode(ByteBuffer.wrap(bytes)).toString();
            require(text.endsWith("\n"), "JSON lines terminate with LF");
            for (String line : text.split("\\R")) {
                JsonNode row = JSON.readTree(line);
                require(
                        row.isObject()
                                && row.size() == 2
                                && row.path("row_payload").isTextual()
                                && Set.of("INSERT", "UPDATE", "UPSERT", "DELETE")
                                        .contains(row.path("row_operation").asText())
                                && JSON.readTree(row.path("row_payload").asText()).isObject(),
                        "typed JSONL frame");
            }
            return;
        }
        String[] values = new String(bytes, StandardCharsets.UTF_8).split("\n", -1);
        require(
                values.length == (file.endsWith(".done") ? 2 : 3)
                        && values[0].equals("v1")
                        && values[1].matches("[0-9a-f]{64}"),
                "versioned exact journal");
        String root = stem(file);
        if (file.endsWith(".intent")) {
            UUID.fromString(values[2]);
            require(files.containsKey(root + ".json"), "intent after immutable data");
        } else if (file.endsWith(".statement")) {
            require(
                    files.containsKey(root + ".intent") && statements.containsKey(values[2]),
                    "known statement after intent");
        } else {
            byte[] known = files.get(root + ".statement");
            require(known != null, "done after statement journal");
            String id = new String(known, StandardCharsets.UTF_8).split("\n", -1)[2];
            require(
                    successState(statements.get(id).path("state").asText()),
                    "done requires confirmed warehouse success");
        }
    }

    private void validateSql(String sql) {
        String query = sql.replaceFirst("^/\\*[^*]*\\*/\\s*", "");
        String target = "`demo`.`sales`.`events`";
        require(
                !sql.contains("DROP ") && !sql.contains("TRUNCATE "),
                "no destructive lifecycle DDL");
        if (query.startsWith("CREATE TABLE IF NOT EXISTS " + target + " (")) {
            require(query.contains(") USING DELTA"), "native scoped Delta DDL");
            return;
        }
        String file = dataFile(sql);
        require(
                files.containsKey(file) && files.containsKey(stem(file) + ".intent"),
                "mutation only after its immutable file intent");
        require(
                sql.contains("from_json(row_payload,") && sql.contains("FAILFAST"),
                "typed fail-fast staged input");
        if (query.startsWith("COPY INTO " + target + " FROM (SELECT ")) {
            require(
                    query.contains(" FILEFORMAT = JSON FILES = ('" + file + "')")
                            && query.contains("'force' = 'false'")
                            && !query.contains("'force' = 'true'"),
                    "one exact native idempotent COPY");
            return;
        }
        require(
                query.startsWith("MERGE INTO " + target + " t USING ")
                        || query.startsWith(
                                "MERGE WITH SCHEMA EVOLUTION INTO " + target + " t USING "),
                "native keyed MERGE target");
        require(
                query.contains("t.`tenant` = s.`tenant` AND t.`id` = s.`id`"),
                "full composite match predicate");
        Matcher alias = Pattern.compile("row_operation AS ([A-Za-z_][A-Za-z0-9_]*)").matcher(query);
        require(alias.find(), "native operation projection");
        String op = "s." + alias.group(1);
        require(
                query.contains("WHEN MATCHED AND " + op + " = 'DELETE' THEN DELETE")
                        && query.contains("WHEN MATCHED AND " + op + " = 'INSERT' THEN UPDATE SET")
                        && query.contains("raise_error(")
                        && query.contains(
                                "WHEN MATCHED AND "
                                        + op
                                        + " IN ('UPDATE', 'UPSERT') THEN UPDATE SET")
                        && query.contains(
                                "WHEN NOT MATCHED AND "
                                        + op
                                        + " IN ('INSERT', 'UPSERT') THEN INSERT"),
                "distinct native operation clauses");
    }

    private void apply(ObjectNode statement, JsonNode control) throws IOException {
        if (statement.path("applied").asBoolean(false)) return;
        String sql = statement.path("sql").asText();
        if (sql.startsWith("CREATE TABLE")) {
            statement.put("applied", true);
            return;
        }
        String file = dataFile(sql);
        boolean copy = sql.contains("COPY INTO ");
        if (copy && !copied.add(file)) {
            statement.put("applied", true);
            return;
        }
        for (String line : new String(files.get(file), StandardCharsets.UTF_8).split("\\R")) {
            JsonNode frame = JSON.readTree(line),
                    row = JSON.readTree(frame.path("row_payload").asText());
            String operation = frame.path("row_operation").asText();
            int at = -1;
            if (!copy)
                for (int i = 0; i < table.size(); i++)
                    if (key(table.get(i)).equals(key(row))) {
                        at = i;
                        break;
                    }
            if (copy) table.add(row);
            else if (operation.equals("DELETE")) {
                if (at >= 0) table.remove(at);
            } else if (operation.equals("INSERT") && at >= 0) {
                statement.put("state", "FAILED");
                return;
            } else if (at >= 0) table.set(at, row);
            else if (operation.equals("INSERT") || operation.equals("UPSERT")) table.add(row);
        }
        statement.put("applied", true);
    }

    private void replyStatement(
            HttpExchange exchange, ObjectNode statement, JsonNode control, String name)
            throws IOException {
        ObjectNode result =
                JSON.createObjectNode()
                        .put(
                                "statement_id",
                                control.path("wrong_poll_id").asBoolean(false)
                                                && exchange.getRequestMethod().equals("GET")
                                        ? "other-statement"
                                        : statement.path("statement_id").asText());
        ObjectNode status =
                result.putObject("status").put("state", statement.path("state").asText());
        if (statement.path("state").asText().equals("FAILED")
                || statement.path("state").asText().equals("CANCELED")) {
            status.putObject("error")
                    .put("error_code", "FIXTURE_SQL_FAILURE")
                    .put("message", "private-provider-message");
        }
        if (control.path("trickle_sql").asBoolean(false)) {
            stream(exchange, name, result.toString().getBytes(StandardCharsets.UTF_8), false);
            return;
        }
        reply(exchange, 200, result.toString().getBytes(StandardCharsets.UTF_8));
    }

    private void snapshot(String name) throws IOException {
        ObjectNode snapshot = JSON.createObjectNode();
        ObjectNode stored = snapshot.putObject("files");
        files.forEach((file, bytes) -> stored.put(file, Base64.getEncoder().encodeToString(bytes)));
        ArrayNode rows = snapshot.putArray("rows");
        table.forEach(rows::add);
        ArrayNode sql = snapshot.putArray("statements");
        statements.values().forEach(sql::add);
        Files.writeString(directory.resolve(name + ".workspace"), snapshot.toString());
    }

    private static String dataFile(String sql) {
        Matcher matcher = Pattern.compile("([A-Za-z0-9_-]{1,190}\\.json)").matcher(sql);
        require(matcher.find(), "one owned staged file");
        String file = matcher.group(1);
        require(!matcher.find(), "single-file SQL");
        return file;
    }

    private static String key(JsonNode row) {
        return row.path("tenant").toString() + "\n" + row.path("id").toString();
    }

    private static String stem(String file) {
        return file.substring(0, file.lastIndexOf('.'));
    }

    private static boolean successState(String state) {
        return state.equals("SUCCEEDED") || state.equals("CLOSED");
    }

    private static void require(boolean valid, String reason) {
        if (!valid) throw new IllegalArgumentException(reason);
    }

    private static void reply(HttpExchange exchange, int status, byte[] bytes) throws IOException {
        exchange.getResponseHeaders().set("Content-Type", "application/json; charset=utf-8");
        exchange.sendResponseHeaders(status, bytes.length == 0 ? -1 : bytes.length);
        if (bytes.length > 0)
            try (OutputStream out = exchange.getResponseBody()) {
                out.write(bytes);
            }
    }

    private void stream(HttpExchange exchange, String name, byte[] body, boolean partial)
            throws IOException {
        exchange.getResponseHeaders().set("Content-Type", "application/json; charset=utf-8");
        exchange.sendResponseHeaders(200, 0);
        try (OutputStream output = exchange.getResponseBody()) {
            output.write(body.length == 0 ? '{' : body[0]);
            output.flush();
            append(name, ".started", Long.toString(System.currentTimeMillis()));
            if (partial) {
                if (release(name)) {
                    output.write(body, 1, body.length - 1);
                }
            } else {
                long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(45);
                while (System.nanoTime() - deadline < 0) {
                    output.write(' ');
                    output.flush();
                    Thread.sleep(50L);
                }
            }
        } catch (IOException closed) {
            append(name, ".disconnect", Long.toString(System.currentTimeMillis()));
        } catch (InterruptedException interrupted) {
            Thread.currentThread().interrupt();
        }
    }

    private boolean release(String name) {
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(120);
        try {
            while (!Files.exists(directory.resolve(name + ".release"))) {
                if (Files.exists(directory.resolve("stop")) || System.nanoTime() - deadline >= 0) {
                    return false;
                }
                Thread.sleep(25L);
            }
            return true;
        } catch (InterruptedException interrupted) {
            Thread.currentThread().interrupt();
            return false;
        }
    }

    private static Map<String, String> query(String query) {
        Map<String, String> values = new HashMap<>();
        if (query == null || query.isEmpty()) {
            return values;
        }
        for (String pair : query.split("&")) {
            String[] parts = pair.split("=", 2);
            String key = URLDecoder.decode(parts[0], StandardCharsets.UTF_8);
            if (values.put(
                            key,
                            URLDecoder.decode(
                                    parts.length == 2 ? parts[1] : "", StandardCharsets.UTF_8))
                    != null) {
                throw new IllegalArgumentException("duplicate query parameter");
            }
        }
        return values;
    }

    private void reject(HttpExchange exchange, String name, String reason) throws IOException {
        append(name, ".invalid", reason);
        exchange.sendResponseHeaders(500, -1);
    }

    private void append(String name, String suffix, String value) throws IOException {
        Files.writeString(
                directory.resolve(name + suffix),
                value + "\n",
                StandardOpenOption.CREATE,
                StandardOpenOption.APPEND);
    }
}
