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
package org.apache.seatunnel.e2e.connector.tableaucrm;

import org.apache.seatunnel.shade.com.fasterxml.jackson.databind.JsonNode;
import org.apache.seatunnel.shade.com.fasterxml.jackson.databind.ObjectMapper;
import org.apache.seatunnel.shade.com.fasterxml.jackson.databind.node.ArrayNode;
import org.apache.seatunnel.shade.com.fasterxml.jackson.databind.node.ObjectNode;

import com.sun.net.httpserver.HttpExchange;
import com.sun.net.httpserver.HttpsConfigurator;
import com.sun.net.httpserver.HttpsServer;

import javax.net.ssl.KeyManagerFactory;
import javax.net.ssl.SSLContext;

import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.net.InetSocketAddress;
import java.net.URLDecoder;
import java.nio.ByteBuffer;
import java.nio.ByteOrder;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;
import java.security.GeneralSecurityException;
import java.security.KeyFactory;
import java.security.KeyStore;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.security.Signature;
import java.security.spec.X509EncodedKeySpec;
import java.util.ArrayList;
import java.util.Base64;
import java.util.HashMap;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.regex.Matcher;
import java.util.regex.Pattern;
import java.util.zip.CRC32;
import java.util.zip.DataFormatException;
import java.util.zip.Inflater;

/**
 * Checks independent CRM Analytics object, ownership and multipart CSV contracts over real TLS.
 *
 * <p>The production hostname resolves to this loopback peer only in the owned engine container.
 * Object IDs, owner lookups, compressed bytes and CSV parsing are independent of production
 * connector classes; the fixture does not represent a live Salesforce organization.
 */
public final class TableauPeer {
    static final String HOST = "fixture.my.salesforce.com";
    static final String SECRET = "synthetic-tableau-token+/=";
    static final String PASSWORD = "test-only-tableau-keystore-password";
    private static final ObjectMapper JSON = new ObjectMapper();
    private final Path directory;
    static final String LOGIN = "login.salesforce.com";
    static final String JWT_TOKEN = "synthetic-tableau-jwt-token";
    private static final String BASE = "/services/data/v66.0/";
    private static final String HEADERS = "sobjects/InsightsExternalData";
    private static final String PARTS = "sobjects/InsightsExternalDataPart";
    private static final String STATUS_FIELDS =
            "Id,FileName,EdgemartAlias,EdgemartContainer,Operation,Action,Status,Format";
    private final Map<String, ObjectNode> uploads = new LinkedHashMap<>();
    private final Map<String, List<ObjectNode>> parts = new HashMap<>();
    private final Map<String, Integer> reads = new HashMap<>(), ownerChecks = new HashMap<>();
    private final Set<String> checkedParts = new HashSet<>(), applied = new HashSet<>();
    private final Map<String, List<JsonNode>> datasets = new HashMap<>();
    private int nextHeader, nextPart, readFailures;
    private String scenario;

    private TableauPeer(Path directory) {
        this.directory = directory;
    }

    /**
     * Starts a container-local HTTPS peer and stops when its owner writes a shutdown marker.
     *
     * <p>The test CA is passed explicitly to the source and never changes the machine trust store.
     */
    public static void main(String[] args) throws Exception {
        TableauPeer peer = new TableauPeer(Path.of(args[0]));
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
                peer.refresh();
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

    private synchronized void refresh() throws IOException {
        Path active = directory.resolve("active");
        if (!Files.exists(active)) return;
        String name = Files.readString(active).trim();
        if (!name.equals(scenario))
            select(name, JSON.readTree(Files.readString(directory.resolve(name + ".json"))));
    }

    private void select(String name, JsonNode control) throws IOException {
        if (name.equals(scenario)) return;
        scenario = name;
        readFailures = 0;
        if (!control.path("preserve_workspace").asBoolean(false)) {
            uploads.clear();
            parts.clear();
            reads.clear();
            ownerChecks.clear();
            checkedParts.clear();
            applied.clear();
            datasets.clear();
            nextHeader = nextPart = 0;
            List<JsonNode> seed = new ArrayList<>();
            control.path("seed").forEach(seed::add);
            datasets.put("fixtureDataset", seed);
        }
        snapshot(name);
    }

    private synchronized void handle(HttpExchange exchange) throws IOException {
        String name = Files.readString(directory.resolve("active")).trim();
        try {
            JsonNode c = JSON.readTree(Files.readString(directory.resolve(name + ".json")));
            select(name, c);
            byte[] bytes = exchange.getRequestBody().readNBytes(16 * 1024 * 1024 + 1);
            require(bytes.length <= 16 * 1024 * 1024, "bounded native request");
            String host = exchange.getRequestHeaders().getFirst("Host"),
                    method = exchange.getRequestMethod(),
                    path = exchange.getRequestURI().getRawPath();
            append(
                    name,
                    ".requests",
                    JSON.createObjectNode()
                            .put("host", host)
                            .put("method", method)
                            .put("path", path)
                            .put("time", System.currentTimeMillis())
                            .toString());
            if (LOGIN.equals(host)) {
                jwt(exchange, bytes, c, name);
                return;
            }
            require(
                    HOST.equals(host)
                            && ("Bearer " + (c.path("jwt").asBoolean(false) ? JWT_TOKEN : SECRET))
                                    .equals(exchange.getRequestHeaders().getFirst("Authorization"))
                            && !exchange.getRequestHeaders().containsKey("Cookie")
                            && !exchange.getRequestHeaders().containsKey("x-api-key"),
                    "tenant authentication and isolation");
            require(path.startsWith(BASE), "versioned tenant API");
            if (c.path("redirect").asBoolean(false)) {
                exchange.getResponseHeaders()
                        .set("Location", "https://tableau-trap.invalid/private");
                reply(exchange, 302, null);
                return;
            }
            String route = path.substring(BASE.length());
            if (method.equals("GET") && readFailures < c.path("transient_reads").asInt()) {
                readFailures++;
                exchange.getResponseHeaders().set("Retry-After", c.path("retry_after").asText("0"));
                reply(exchange, 429, JSON.createObjectNode());
                return;
            }
            if (method.equals("GET") && route.equals("query")) {
                Map<String, String> query = query(exchange.getRequestURI().getRawQuery());
                require(query.size() == 1 && query.containsKey("q"), "one fenced SOQL query");
                String sql = query.get("q");
                append(name, ".queries", sql);
                ArrayNode records = JSON.createArrayNode();
                Matcher owner =
                        Pattern.compile(
                                        "SELECT Id,FileName,EdgemartAlias,EdgemartContainer,Operation,Action,Status,Format FROM InsightsExternalData WHERE FileName LIKE '(SeaTunnel[0-9a-f]{32})%' LIMIT 2")
                                .matcher(sql);
                if (owner.matches()) {
                    String prefix = owner.group(1);
                    ownerChecks.merge(prefix, 1, Integer::sum);
                    uploads.values().stream()
                            .filter(h -> h.path("FileName").asText().startsWith(prefix))
                            .forEach(h -> records.add(status(h)));
                    if (c.path("owner_duplicates").asBoolean(false)) {
                        while (records.size() < 2)
                            records.add(
                                    JSON.createObjectNode()
                                            .put("Id", objectId("06V", 900 + records.size()))
                                            .put("FileName", prefix + "_" + "a".repeat(64)));
                    }
                } else {
                    Matcher part =
                            Pattern.compile(
                                            "SELECT Id,InsightsExternalDataId,PartNumber FROM InsightsExternalDataPart WHERE InsightsExternalDataId = '([A-Za-z0-9]{15,18})' ORDER BY PartNumber LIMIT 1025")
                                    .matcher(sql);
                    require(
                            part.matches() && uploads.containsKey(part.group(1)),
                            "exact acknowledged parent query");
                    String parent = part.group(1);
                    checkedParts.add(parent);
                    for (ObjectNode p : parts.get(parent)) {
                        ObjectNode row =
                                JSON.createObjectNode()
                                        .put("Id", p.path("Id").asText())
                                        .put(
                                                "InsightsExternalDataId",
                                                c.path("wrong_part_parent").asBoolean(false)
                                                        ? objectId("06V", 999)
                                                        : parent)
                                        .put("PartNumber", p.path("PartNumber").asInt());
                        if (c.path("wrong_part_number").asBoolean(false)) row.put("PartNumber", 2);
                        records.add(row);
                    }
                }
                ObjectNode response =
                        JSON.createObjectNode()
                                .put("done", !c.path("incomplete_query").asBoolean(false))
                                .put("totalSize", records.size());
                response.set("records", records);
                if (c.path("incomplete_query").asBoolean(false))
                    response.put("nextRecordsUrl", "https://foreign.invalid/private");
                reply(exchange, 200, response);
                snapshot(name);
                return;
            }
            require(
                    exchange.getRequestURI().getRawQuery() == null || method.equals("GET"),
                    "no mutation query credentials");
            if (method.equals("POST") && route.equals(HEADERS)) {
                JsonNode body = JSON.readTree(bytes);
                require(
                        body.isObject()
                                && "Csv".equals(body.path("Format").asText())
                                && "None".equals(body.path("Action").asText()),
                        "native staged header");
                String file = body.path("FileName").asText();
                require(
                        file.matches("SeaTunnel[0-9a-f]{32}_[0-9a-f]{64}"),
                        "owned deterministic file identity");
                require(
                        ownerChecks.containsKey(file.substring(0, 41)),
                        "owner preflight before create");
                if (c.has("header_http")) {
                    exchange.getResponseHeaders().set("Retry-After", "0");
                    reply(exchange, c.path("header_http").asInt(), JSON.createObjectNode());
                    return;
                }
                String id = objectId("06V", ++nextHeader);
                ObjectNode header = ((ObjectNode) body).deepCopy();
                header.put("Id", id).put("Status", "New");
                uploads.put(id, header);
                parts.put(id, new ArrayList<>());
                append(name, ".headers", header.toString());
                snapshot(name);
                if (c.path("drop_header").asBoolean(false)) {
                    exchange.close();
                    return;
                }
                ObjectNode receipt =
                        JSON.createObjectNode()
                                .put(
                                        "id",
                                        c.path("invalid_header_id").asBoolean(false)
                                                ? "../foreign"
                                                : id)
                                .put("success", true);
                receipt.putArray("errors");
                reply(exchange, 201, receipt);
                return;
            }
            if (method.equals("POST") && route.equals(PARTS)) {
                JsonNode body = JSON.readTree(bytes);
                String parent = body.path("InsightsExternalDataId").asText();
                require(
                        uploads.containsKey(parent)
                                && "None".equals(uploads.get(parent).path("Action").asText()),
                        "part belongs to an editable owned header");
                byte[] data = Base64.getDecoder().decode(body.path("DataFile").asText());
                require(
                        data.length > 0
                                && data.length < 10000000
                                && data.length <= c.path("part_bytes").asInt(1024),
                        "native raw part byte bound");
                List<ObjectNode> list = parts.get(parent);
                require(
                        body.path("PartNumber").isIntegralNumber()
                                && body.path("PartNumber").asInt() == list.size() + 1,
                        "contiguous parts start at one");
                String id = objectId("06W", ++nextPart);
                ObjectNode part = ((ObjectNode) body).deepCopy().put("Id", id);
                list.add(part);
                append(name, ".parts", part.toString());
                snapshot(name);
                if (c.path("drop_part").asBoolean(false)) {
                    exchange.close();
                    return;
                }
                if (c.has("part_http")) {
                    exchange.getResponseHeaders().set("Retry-After", "0");
                    reply(exchange, c.path("part_http").asInt(), JSON.createObjectNode());
                    return;
                }
                ObjectNode ack =
                        JSON.createObjectNode()
                                .put(
                                        "id",
                                        c.path("duplicate_part_id").asBoolean(false)
                                                ? objectId("06W", 1)
                                                : id)
                                .put("success", true);
                ack.putArray("errors");
                reply(exchange, 201, ack);
                return;
            }
            if (route.startsWith(HEADERS + "/")) {
                String id = route.substring(HEADERS.length() + 1);
                require(uploads.containsKey(id), "exact owned upload ID");
                ObjectNode header = uploads.get(id);
                if (method.equals("GET")) {
                    require(
                            query(exchange.getRequestURI().getRawQuery())
                                    .equals(Map.of("fields", STATUS_FIELDS)),
                            "exact header field projection");
                    if ("Process".equals(header.path("Action").asText())) {
                        JsonNode states = c.path("states");
                        int at = reads.merge(id, 1, Integer::sum) - 1;
                        header.put(
                                "Status",
                                states.isArray() && !states.isEmpty()
                                        ? states.get(Math.min(at, states.size() - 1)).asText()
                                        : "Completed");
                        if (header.path("Status").asText().equals("Completed")) apply(header, name);
                    }
                    ObjectNode result = status(header);
                    if (Set.of("Failed", "CompletedWithWarnings", "NotProcessed", "Aborted")
                            .contains(header.path("Status").asText()))
                        result.put("StatusMessage", "private-provider-message");
                    if (c.path("wrong_header_owner").asBoolean(false))
                        result.put("FileName", "SeaTunnel" + "f".repeat(32) + "_" + "f".repeat(64));
                    if (c.path("trickle_status").asBoolean(false)) {
                        stream(
                                exchange,
                                name,
                                result.toString().getBytes(StandardCharsets.UTF_8),
                                false);
                        return;
                    }
                    reply(exchange, 200, result);
                    snapshot(name);
                    return;
                }
                require(
                        method.equals("PATCH")
                                && JSON.readTree(bytes)
                                        .equals(JSON.createObjectNode().put("Action", "Process")),
                        "native Process transition only");
                require(
                        "None".equals(header.path("Action").asText())
                                && checkedParts.contains(id)
                                && ownerChecks.getOrDefault(
                                                header.path("FileName").asText().substring(0, 41),
                                                0)
                                        >= 2,
                        "unique owner and complete parts before Process");
                decode(header);
                append(name, ".process", id);
                if (c.has("process_http")) {
                    exchange.getResponseHeaders().set("Retry-After", "0");
                    reply(exchange, c.path("process_http").asInt(), null);
                    return;
                }
                header.put("Action", "Process").put("Status", "Queued");
                snapshot(name);
                if (c.path("drop_process_reply").asBoolean(false)) {
                    exchange.close();
                    return;
                }
                reply(exchange, 204, null);
                return;
            }
            if (method.equals("POST") && route.equals("wave/dataflowjobs")) {
                JsonNode body = JSON.readTree(bytes);
                require(
                        body.equals(
                                JSON.createObjectNode()
                                        .put("dataflowId", objectId("02K", 1))
                                        .put("command", "start")),
                        "start existing dataflow only");
                require(applied.size() > 0, "dataflow after successful dataset completion");
                append(name, ".dataflow", body.toString());
                if (c.path("drop_dataflow").asBoolean(false)) {
                    exchange.close();
                    return;
                }
                reply(
                        exchange,
                        c.path("dataflow_status").asInt(201),
                        JSON.createObjectNode().put("id", objectId("03C", 1)));
                return;
            }
            throw new IllegalArgumentException("unexpected tenant route or method");
        } catch (IllegalArgumentException | DataFormatException invalid) {
            reject(exchange, name, "invalid native request: " + invalid.getMessage());
        } finally {
            exchange.close();
        }
    }

    private void jwt(HttpExchange exchange, byte[] body, JsonNode c, String name)
            throws IOException {
        try {
            require(
                    exchange.getRequestMethod().equals("POST")
                            && exchange.getRequestURI()
                                    .getRawPath()
                                    .equals("/services/oauth2/token")
                            && exchange.getRequestURI().getRawQuery() == null
                            && exchange.getRequestHeaders().getFirst("Authorization") == null,
                    "login-only JWT exchange");
            Map<String, String> form = query(new String(body, StandardCharsets.UTF_8));
            require(
                    form.size() == 2
                            && "urn:ietf:params:oauth:grant-type:jwt-bearer"
                                    .equals(form.get("grant_type")),
                    "native JWT form");
            String[] pieces = form.get("assertion").split("\\.");
            require(pieces.length == 3, "signed JWT segments");
            JsonNode claims = JSON.readTree(Base64.getUrlDecoder().decode(pieces[1]));
            JsonNode header = JSON.readTree(Base64.getUrlDecoder().decode(pieces[0]));
            long expires = claims.path("exp").asLong(), now = System.currentTimeMillis() / 1000;
            require(
                    "RS256".equals(header.path("alg").asText())
                            && "fixtureClient".equals(claims.path("iss").asText())
                            && "fixture@example.test".equals(claims.path("sub").asText())
                            && ("https://" + LOGIN).equals(claims.path("aud").asText())
                            && expires > now
                            && expires <= now + 180,
                    "tenant-scoped short-lived JWT claims");
            Signature signature = Signature.getInstance("SHA256withRSA");
            signature.initVerify(
                    KeyFactory.getInstance("RSA")
                            .generatePublic(
                                    new X509EncodedKeySpec(
                                            Files.readAllBytes(
                                                    directory.resolve("jwt-public.der")))));
            signature.update((pieces[0] + "." + pieces[1]).getBytes(StandardCharsets.US_ASCII));
            require(
                    signature.verify(Base64.getUrlDecoder().decode(pieces[2])),
                    "verified RSA assertion signature");
            append(name, ".jwt", "verified");
            reply(
                    exchange,
                    200,
                    JSON.createObjectNode()
                            .put("access_token", JWT_TOKEN)
                            .put("token_type", "Bearer")
                            .put(
                                    "instance_url",
                                    c.path("wrong_tenant").asBoolean(false)
                                            ? "https://foreign.my.salesforce.com"
                                            : "https://" + HOST));
        } catch (GeneralSecurityException invalid) {
            reject(exchange, name, "invalid JWT signature");
        }
    }

    private ObjectNode status(ObjectNode header) {
        ObjectNode result = JSON.createObjectNode();
        for (String field : STATUS_FIELDS.split(","))
            result.set(field, header.has(field) ? header.get(field) : JSON.nullNode());
        return result;
    }

    private byte[] decode(ObjectNode header) throws IOException, DataFormatException {
        ByteArrayOutputStream compressed = new ByteArrayOutputStream();
        for (ObjectNode part : parts.get(header.path("Id").asText()))
            compressed.write(Base64.getDecoder().decode(part.path("DataFile").asText()));
        byte[] input = compressed.toByteArray();
        require(
                input.length >= 18
                        && input[0] == 31
                        && (input[1] & 255) == 139
                        && input[2] == 8
                        && (input[3] & 224) == 0,
                "valid gzip header");
        int offset = 10, flags = input[3] & 255;
        if ((flags & 4) != 0) {
            require(offset + 2 < input.length, "gzip extra length");
            int size = (input[offset] & 255) | ((input[offset + 1] & 255) << 8);
            offset += size + 2;
        }
        if ((flags & 8) != 0) {
            while (offset < input.length && input[offset++] != 0) {}
        }
        if ((flags & 16) != 0) {
            while (offset < input.length && input[offset++] != 0) {}
        }
        if ((flags & 2) != 0) {
            require(offset + 2 < input.length, "gzip header checksum");
            CRC32 headerCrc = new CRC32();
            headerCrc.update(input, 0, offset);
            require(
                    (headerCrc.getValue() & 65535)
                            == ((input[offset] & 255) | ((input[offset + 1] & 255) << 8)),
                    "gzip header CRC");
            offset += 2;
        }
        require(offset + 8 < input.length, "complete gzip member");
        Inflater inflater = new Inflater(true);
        ByteArrayOutputStream plain = new ByteArrayOutputStream();
        try {
            inflater.setInput(input, offset, input.length - offset);
            byte[] block = new byte[4096];
            while (!inflater.finished()) {
                int count = inflater.inflate(block);
                require(
                        (count > 0 || inflater.finished())
                                && plain.size() + count <= 8 * 1024 * 1024,
                        "complete bounded deflate data");
                plain.write(block, 0, count);
            }
            require(inflater.getRemaining() == 8, "parts reconstruct exactly one gzip member");
        } finally {
            inflater.end();
        }
        byte[] data = plain.toByteArray();
        CRC32 crc = new CRC32();
        crc.update(data);
        ByteBuffer tail =
                ByteBuffer.wrap(input, input.length - 8, 8).order(ByteOrder.LITTLE_ENDIAN);
        require(
                Integer.toUnsignedLong(tail.getInt()) == crc.getValue()
                        && Integer.toUnsignedLong(tail.getInt()) == data.length,
                "gzip CRC and original size");
        String hex;
        try {
            hex = hex(MessageDigest.getInstance("SHA-256").digest(data));
        } catch (NoSuchAlgorithmException impossible) {
            throw new AssertionError(impossible);
        }
        require(
                header.path("FileName").asText().endsWith("_" + hex),
                "fingerprint covers uncompressed CSV");
        return data;
    }

    private void apply(ObjectNode header, String name) throws IOException, DataFormatException {
        String id = header.path("Id").asText();
        if (!applied.add(id)) return;
        byte[] data = decode(header);
        String csv = StandardCharsets.UTF_8.newDecoder().decode(ByteBuffer.wrap(data)).toString();
        append(name, ".csv", Base64.getEncoder().encodeToString(data));
        List<List<JsonNode>> parsed = csv(csv);
        List<String> names = new ArrayList<>();
        String key = null;
        if (header.has("MetadataJson")) {
            JsonNode metadata =
                    JSON.readTree(Base64.getDecoder().decode(header.path("MetadataJson").asText()));
            for (JsonNode field : metadata.path("objects").path(0).path("fields")) {
                names.add(field.path("name").asText());
                if (field.path("isUniqueId").asBoolean(false)) key = field.path("name").asText();
            }
            if (metadata.path("fileFormat").path("numberOfLinesToIgnore").asInt() == 1)
                parsed.remove(0);
        } else {
            parsed.remove(0).forEach(n -> names.add(n.asText()));
        }
        String alias = header.path("EdgemartAlias").asText();
        List<JsonNode> target = datasets.computeIfAbsent(alias, ignored -> new ArrayList<>());
        String operation = header.path("Operation").asText();
        if (operation.equals("Overwrite")) target.clear();
        for (List<JsonNode> record : parsed) {
            require(record.size() == names.size(), "native CSV field count");
            ObjectNode row = JSON.createObjectNode();
            for (int i = 0; i < names.size(); i++) row.set(names.get(i), record.get(i));
            int found = -1;
            if (key != null)
                for (int i = 0; i < target.size(); i++)
                    if (target.get(i).path(key).equals(row.path(key))) {
                        found = i;
                        break;
                    }
            if (operation.equals("Delete")) {
                if (found >= 0) target.remove(found);
            } else if (operation.equals("Upsert") && found >= 0) target.set(found, row);
            else target.add(row);
        }
    }

    private static List<List<JsonNode>> csv(String text) {
        List<List<JsonNode>> rows = new ArrayList<>();
        List<JsonNode> fields = new ArrayList<>();
        StringBuilder value = new StringBuilder();
        boolean quoted = false, enclosed = false, closed = false;
        for (int i = 0; i < text.length(); i++) {
            char c = text.charAt(i);
            if (quoted) {
                if (c == '"') {
                    if (i + 1 < text.length() && text.charAt(i + 1) == '"') {
                        value.append('"');
                        i++;
                    } else {
                        quoted = false;
                        closed = true;
                    }
                } else value.append(c);
            } else if (c == '"') {
                require(value.length() == 0 && !closed, "CSV opening quote");
                quoted = true;
                enclosed = true;
            } else if (c == ',' || c == '\r') {
                fields.add(
                        value.length() == 0 && !enclosed
                                ? JSON.nullNode()
                                : JSON.getNodeFactory().textNode(value.toString()));
                value.setLength(0);
                enclosed = closed = false;
                if (c == '\r') {
                    require(
                            i + 1 < text.length() && text.charAt(++i) == '\n',
                            "CRLF record separator");
                    rows.add(fields);
                    fields = new ArrayList<>();
                }
            } else {
                require(!closed && c != '\n', "CSV content after quote or bare LF");
                value.append(c);
            }
        }
        require(!quoted && value.length() == 0 && fields.isEmpty(), "complete CRLF CSV records");
        return rows;
    }

    private void snapshot(String name) throws IOException {
        ObjectNode root = JSON.createObjectNode();
        ArrayNode headers = root.putArray("headers");
        uploads.values().forEach(headers::add);
        ObjectNode data = root.putObject("datasets");
        datasets.forEach(
                (alias, rows) -> {
                    ArrayNode values = data.putArray(alias);
                    rows.forEach(values::add);
                });
        Files.writeString(directory.resolve(name + ".workspace"), root.toString());
    }

    private static String objectId(String prefix, int number) {
        return prefix + String.format(Locale.ROOT, "%012d", number) + "AAA";
    }

    private static String hex(byte[] bytes) {
        StringBuilder result = new StringBuilder();
        for (byte b : bytes) result.append(String.format(Locale.ROOT, "%02x", b & 255));
        return result.toString();
    }

    private static void require(boolean valid, String reason) {
        if (!valid) throw new IllegalArgumentException(reason);
    }

    private static void reply(HttpExchange exchange, int code, JsonNode body) throws IOException {
        byte[] bytes =
                body == null ? new byte[0] : body.toString().getBytes(StandardCharsets.UTF_8);
        exchange.getResponseHeaders().set("Content-Type", "application/json; charset=utf-8");
        exchange.sendResponseHeaders(code, bytes.length == 0 ? -1 : bytes.length);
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
