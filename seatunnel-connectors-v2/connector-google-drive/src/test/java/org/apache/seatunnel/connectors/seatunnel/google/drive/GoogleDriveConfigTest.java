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

package org.apache.seatunnel.connectors.seatunnel.google.drive;

import org.apache.seatunnel.shade.com.fasterxml.jackson.databind.ObjectMapper;
import org.apache.seatunnel.shade.com.fasterxml.jackson.databind.node.ObjectNode;

import org.apache.seatunnel.api.common.JobContext;
import org.apache.seatunnel.api.configuration.ReadonlyConfig;
import org.apache.seatunnel.api.table.catalog.CatalogTable;
import org.apache.seatunnel.api.table.factory.Factory;
import org.apache.seatunnel.api.table.factory.TableSourceFactory;
import org.apache.seatunnel.api.table.factory.TableSourceFactoryContext;
import org.apache.seatunnel.api.table.type.BasicType;
import org.apache.seatunnel.api.table.type.PrimitiveByteArrayType;
import org.apache.seatunnel.common.constants.JobMode;

import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

import com.google.auth.oauth2.ServiceAccountCredentials;
import com.sun.net.httpserver.HttpServer;

import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.ObjectInputStream;
import java.io.ObjectOutputStream;
import java.io.OutputStream;
import java.net.InetSocketAddress;
import java.nio.charset.StandardCharsets;
import java.security.KeyPair;
import java.security.KeyPairGenerator;
import java.time.Instant;
import java.time.ZoneOffset;
import java.time.format.DateTimeFormatter;
import java.util.Base64;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.ServiceLoader;
import java.util.concurrent.atomic.AtomicInteger;

class GoogleDriveConfigTest {
    private static final ObjectMapper JSON = new ObjectMapper();

    static Map<String, Object> validOptions() {
        Map<String, Object> options = new LinkedHashMap<>();
        options.put("folder_id", "1AbCdEf_gh-IJ");
        return options;
    }

    @Test
    void sourceCanBeSerializedForWorkersBeforeLoadingCredentials() throws Exception {
        GoogleDriveSource source = new GoogleDriveSource(ReadonlyConfig.fromMap(validOptions()));
        ByteArrayOutputStream bytes = new ByteArrayOutputStream();
        try (ObjectOutputStream output = new ObjectOutputStream(bytes)) {
            output.writeObject(source);
        }
        try (ObjectInputStream input =
                new ObjectInputStream(new ByteArrayInputStream(bytes.toByteArray()))) {
            GoogleDriveSource restored = (GoogleDriveSource) input.readObject();
            Assertions.assertEquals(
                    source.getProducedCatalogTables().get(0).getSeaTunnelRowType(),
                    restored.getProducedCatalogTables().get(0).getSeaTunnelRowType());
        }
    }

    @Test
    void appliesDocumentedDefaults() {
        GoogleDriveConfig config = new GoogleDriveConfig(ReadonlyConfig.fromMap(validOptions()));
        Assertions.assertEquals("1AbCdEf_gh-IJ", config.getFolderId());
        Assertions.assertFalse(config.isIncludeContent());
        Assertions.assertEquals(10_000_000L, config.getMaxFileSizeBytes());
        Assertions.assertEquals(100, config.getPageSize());
        Assertions.assertEquals("https://www.googleapis.com", config.getEndpoint());
        Assertions.assertTrue(config.isDefaultEndpoint());
    }

    @Test
    void exposesFixedSchemaInSpecifiedOrderAndTypes() {
        CatalogTable table =
                new GoogleDriveConfig(ReadonlyConfig.fromMap(validOptions())).getTable();
        org.apache.seatunnel.api.table.type.SeaTunnelRowType rowType = table.getSeaTunnelRowType();
        Assertions.assertArrayEquals(
                new String[] {
                    "file_id",
                    "parent_id",
                    "name",
                    "mime_type",
                    "modified_time",
                    "size_bytes",
                    "content_mime_type",
                    "content"
                },
                rowType.getFieldNames());
        Assertions.assertEquals(BasicType.STRING_TYPE, rowType.getFieldType(0));
        Assertions.assertEquals(BasicType.STRING_TYPE, rowType.getFieldType(1));
        Assertions.assertEquals(BasicType.STRING_TYPE, rowType.getFieldType(2));
        Assertions.assertEquals(BasicType.STRING_TYPE, rowType.getFieldType(3));
        Assertions.assertEquals(BasicType.STRING_TYPE, rowType.getFieldType(4));
        Assertions.assertEquals(BasicType.LONG_TYPE, rowType.getFieldType(5));
        Assertions.assertEquals(BasicType.STRING_TYPE, rowType.getFieldType(6));
        Assertions.assertEquals(PrimitiveByteArrayType.INSTANCE, rowType.getFieldType(7));
        Assertions.assertNotNull(table.getTableSchema().getPrimaryKey());
        Assertions.assertEquals(
                java.util.Collections.singletonList("file_id"),
                table.getTableSchema().getPrimaryKey().getColumnNames());
    }

    @Test
    void rejectsInvalidFolderIdAndNumericBounds() {
        assertInvalid("folder_id", "bad id with spaces", "folder_id");
        assertInvalid("folder_id", "abc/../../def", "folder_id");
        assertInvalid("folder_id", "", "folder_id");
        assertInvalid("page_size", 0, "page_size");
        assertInvalid("page_size", 1001, "page_size");
        assertInvalid("max_file_size_bytes", 0, "max_file_size_bytes");
        assertInvalid("max_file_size_bytes", 20_000_001, "max_file_size_bytes");
        assertInvalid("max_file_size_bytes", 1_000_000_000, "max_file_size_bytes");
    }

    @Test
    void validatesApiEndpointIsOriginOrNonGoogleMock() {
        Map<String, Object> options = validOptions();
        options.put("api_endpoint", "http://fixture-host:8080/");
        GoogleDriveConfig mock = new GoogleDriveConfig(ReadonlyConfig.fromMap(options));
        Assertions.assertEquals("http://fixture-host:8080", mock.getEndpoint());
        Assertions.assertFalse(mock.isDefaultEndpoint());

        assertInvalid("api_endpoint", "https://example.com/path", "api_endpoint");
        assertInvalid("api_endpoint", "https://user@example.com", "api_endpoint");
        assertInvalid("api_endpoint", "https://example.com?x=1", "api_endpoint");
        assertInvalid("api_endpoint", "ftp://example.com", "api_endpoint");
        assertInvalid("api_endpoint", "https://storage.googleapis.com", "api_endpoint");
        assertInvalid("api_endpoint", "https://evil.googleapis.com", "api_endpoint");
    }

    @Test
    void factoryIsRegisteredAndBuildsSource() {
        TableSourceFactory factory = null;
        for (Factory candidate : ServiceLoader.load(Factory.class)) {
            if (candidate instanceof TableSourceFactory
                    && "GoogleDrive".equals(candidate.factoryIdentifier())) {
                factory = (TableSourceFactory) candidate;
                break;
            }
        }
        Assertions.assertNotNull(
                factory, "GoogleDrive factory must be registered via ServiceLoader");
        Assertions.assertEquals(GoogleDriveSource.class, factory.getSourceClass());
        Assertions.assertTrue(
                factory.optionRule().getRequiredOptions().stream()
                        .flatMap(option -> option.getOptions().stream())
                        .anyMatch(option -> "folder_id".equals(option.key())));

        Map<String, Object> options = validOptions();
        org.apache.seatunnel.api.source.SeaTunnelSource<?, ?, ?> created =
                factory.createSource(
                                new TableSourceFactoryContext(
                                        ReadonlyConfig.fromMap(options),
                                        getClass().getClassLoader()))
                        .createSource();
        Assertions.assertEquals("GoogleDrive", created.getPluginName());
        Assertions.assertEquals(
                org.apache.seatunnel.api.source.Boundedness.BOUNDED, created.getBoundedness());

        GoogleDriveSource source = new GoogleDriveSource(ReadonlyConfig.fromMap(options));
        Assertions.assertEquals(1, source.getProducedCatalogTables().size());
        JobContext streaming = new JobContext();
        streaming.setJobMode(JobMode.STREAMING);
        IllegalArgumentException error =
                Assertions.assertThrows(
                        IllegalArgumentException.class, () -> source.setJobContext(streaming));
        Assertions.assertTrue(error.getMessage().contains("batch jobs only"));
    }

    @Test
    void parsesRetryAfterSecondsAndHttpDatesWithSixtySecondBound() throws Exception {
        Assertions.assertEquals(0L, GoogleDriveSourceReader.retryAfterMillis("0", 1_000L));
        Assertions.assertEquals(60_000L, GoogleDriveSourceReader.retryAfterMillis("60", 1_000L));
        IOException tooLarge =
                Assertions.assertThrows(
                        IOException.class,
                        () -> GoogleDriveSourceReader.retryAfterMillis("61", 1_000L));
        Assertions.assertTrue(tooLarge.getMessage().contains("Retry-After exceeds 60 seconds"));
        IOException invalid =
                Assertions.assertThrows(
                        IOException.class,
                        () -> GoogleDriveSourceReader.retryAfterMillis("soon", 1_000L));
        Assertions.assertTrue(invalid.getMessage().contains("invalid Retry-After header"));

        long now = 1_700_000_000_000L;
        String future =
                DateTimeFormatter.RFC_1123_DATE_TIME.format(
                        Instant.ofEpochMilli(now + 30_000L).atZone(ZoneOffset.UTC));
        Assertions.assertEquals(30_000L, GoogleDriveSourceReader.retryAfterMillis(future, now));
        String late =
                DateTimeFormatter.RFC_1123_DATE_TIME.format(
                        Instant.ofEpochMilli(now + 61_000L).atZone(ZoneOffset.UTC));
        IOException lateError =
                Assertions.assertThrows(
                        IOException.class,
                        () -> GoogleDriveSourceReader.retryAfterMillis(late, now));
        Assertions.assertTrue(lateError.getMessage().contains("Retry-After exceeds 60 seconds"));
    }

    @Test
    void authAcceptsGoogleTokenEndpointForProductionAndRejectsMismatchedMockOrigin()
            throws Exception {
        ServiceAccountCredentials googleToken =
                serviceAccount("https://oauth2.googleapis.com/token");
        new GoogleDriveAuth(googleToken, defaultConfig());

        ServiceAccountCredentials mismatched = serviceAccount("http://other-host:8080/token");
        IOException error =
                Assertions.assertThrows(
                        IOException.class,
                        () ->
                                new GoogleDriveAuth(
                                        mismatched, mockConfig("http://fixture-host:8080")));
        Assertions.assertTrue(error.getMessage().contains("must share the origin"));

        IOException productionMismatch =
                Assertions.assertThrows(
                        IOException.class, () -> new GoogleDriveAuth(mismatched, defaultConfig()));
        Assertions.assertTrue(
                productionMismatch.getMessage().contains("Google's OAuth token endpoint"));
    }

    @Test
    void authRefreshesAndCachesAccessTokenAgainstMockTokenEndpoint() throws Exception {
        AtomicInteger tokenHits = new AtomicInteger();
        HttpServer server = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
        server.createContext(
                "/token",
                exchange -> {
                    try {
                        tokenHits.incrementAndGet();
                        byte[] request =
                                GoogleDriveHttpTransport.readBounded(
                                        exchange.getRequestBody(), 65536);
                        Assertions.assertTrue(request.length > 0);
                        byte[] body =
                                "{\"access_token\":\"fixture-access-token\",\"token_type\":\"Bearer\",\"expires_in\":3600}"
                                        .getBytes(StandardCharsets.UTF_8);
                        exchange.getResponseHeaders().set("Content-Type", "application/json");
                        exchange.sendResponseHeaders(200, body.length);
                        try (OutputStream output = exchange.getResponseBody()) {
                            output.write(body);
                        }
                    } finally {
                        exchange.close();
                    }
                });
        server.start();
        String origin = "http://127.0.0.1:" + server.getAddress().getPort();
        try {
            ServiceAccountCredentials account = serviceAccount(origin + "/token");
            GoogleDriveAuth auth = new GoogleDriveAuth(account, mockConfig(origin));
            Assertions.assertEquals("fixture-access-token", auth.accessToken(false));
            Assertions.assertEquals(1, tokenHits.get());
            Assertions.assertEquals("fixture-access-token", auth.accessToken(false));
            Assertions.assertEquals(1, tokenHits.get(), "unexpired token must be cached");
            Assertions.assertEquals("fixture-access-token", auth.accessToken(true));
            Assertions.assertEquals(2, tokenHits.get(), "forced refresh must exchange a new token");
        } finally {
            server.stop(0);
        }
    }

    @Test
    void authRedactsRefreshFailures() throws Exception {
        HttpServer server = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
        server.createContext(
                "/token",
                exchange -> {
                    byte[] body =
                            "{\"error\":\"invalid_grant\",\"error_description\":\"secret details\"}"
                                    .getBytes(StandardCharsets.UTF_8);
                    exchange.sendResponseHeaders(400, body.length);
                    try (OutputStream output = exchange.getResponseBody()) {
                        output.write(body);
                    } finally {
                        exchange.close();
                    }
                });
        server.start();
        String origin = "http://127.0.0.1:" + server.getAddress().getPort();
        try {
            GoogleDriveAuth auth =
                    new GoogleDriveAuth(serviceAccount(origin + "/token"), mockConfig(origin));
            IOException error =
                    Assertions.assertThrows(IOException.class, () -> auth.accessToken(false));
            Assertions.assertTrue(error.getMessage().contains("details redacted"));
            Assertions.assertFalse(error.getMessage().contains("secret details"));
            Assertions.assertFalse(error.getMessage().contains("invalid_grant"));
        } finally {
            server.stop(0);
        }
    }

    @Test
    void accessTokenFormatIsValidated() throws Exception {
        HttpServer server = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
        server.createContext(
                "/token",
                exchange -> {
                    byte[] request =
                            GoogleDriveHttpTransport.readBounded(exchange.getRequestBody(), 65536);
                    Assertions.assertTrue(request.length > 0);
                    byte[] body =
                            "{\"access_token\":\"bad token\",\"token_type\":\"Bearer\",\"expires_in\":3600}"
                                    .getBytes(StandardCharsets.UTF_8);
                    exchange.getResponseHeaders().set("Content-Type", "application/json");
                    exchange.sendResponseHeaders(200, body.length);
                    try (OutputStream output = exchange.getResponseBody()) {
                        output.write(body);
                    } finally {
                        exchange.close();
                    }
                });
        server.start();
        String origin = "http://127.0.0.1:" + server.getAddress().getPort();
        try {
            GoogleDriveAuth auth =
                    new GoogleDriveAuth(serviceAccount(origin + "/token"), mockConfig(origin));
            IOException error =
                    Assertions.assertThrows(IOException.class, () -> auth.accessToken(false));
            Assertions.assertTrue(error.getMessage().contains("invalid access token"));
        } finally {
            server.stop(0);
        }
    }

    private static void assertInvalid(String key, Object value, String expectedFragment) {
        Map<String, Object> options = validOptions();
        options.put(key, value);
        IllegalArgumentException error =
                Assertions.assertThrows(
                        IllegalArgumentException.class,
                        () -> new GoogleDriveConfig(ReadonlyConfig.fromMap(options)));
        Assertions.assertTrue(
                error.getMessage().contains(expectedFragment),
                "expected '" + expectedFragment + "' in: " + error.getMessage());
    }

    private static GoogleDriveConfig defaultConfig() {
        return new GoogleDriveConfig(ReadonlyConfig.fromMap(validOptions()));
    }

    private static GoogleDriveConfig mockConfig(String endpoint) {
        Map<String, Object> options = validOptions();
        options.put("api_endpoint", endpoint);
        return new GoogleDriveConfig(ReadonlyConfig.fromMap(options));
    }

    private static ServiceAccountCredentials serviceAccount(String tokenUri) throws Exception {
        KeyPairGenerator generator = KeyPairGenerator.getInstance("RSA");
        generator.initialize(2048);
        KeyPair key = generator.generateKeyPair();
        ObjectNode json = JSON.createObjectNode();
        json.put("type", "service_account");
        json.put("project_id", "fixture");
        json.put("private_key_id", "fixture-key");
        json.put(
                "private_key",
                "-----BEGIN PRIVATE KEY-----\n"
                        + Base64.getEncoder().encodeToString(key.getPrivate().getEncoded())
                        + "\n-----END PRIVATE KEY-----\n");
        json.put("client_email", "fixture@example.iam.gserviceaccount.com");
        json.put("client_id", "123");
        json.put("token_uri", tokenUri);
        return ServiceAccountCredentials.fromStream(
                new ByteArrayInputStream(json.toString().getBytes(StandardCharsets.UTF_8)));
    }
}
