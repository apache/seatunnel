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

package org.apache.seatunnel.connectors.seatunnel.sonarqube;

import org.apache.seatunnel.api.source.Collector;
import org.apache.seatunnel.api.table.type.SeaTunnelRow;
import org.apache.seatunnel.connectors.seatunnel.common.source.SingleSplit;
import org.apache.seatunnel.connectors.seatunnel.common.source.SingleSplitReaderContext;

import org.apache.commons.codec.binary.Base64;
import org.apache.commons.logging.LogFactory;
import org.apache.http.Header;
import org.apache.http.HttpHost;
import org.apache.http.auth.AuthScope;
import org.apache.http.auth.AuthenticationException;
import org.apache.http.auth.Credentials;
import org.apache.http.auth.InvalidCredentialsException;
import org.apache.http.auth.UsernamePasswordCredentials;
import org.apache.http.client.methods.CloseableHttpResponse;
import org.apache.http.client.methods.HttpGet;
import org.apache.http.client.protocol.HttpClientContext;
import org.apache.http.conn.routing.HttpRoute;
import org.apache.http.impl.auth.AuthSchemeBase;
import org.apache.http.impl.client.BasicCredentialsProvider;
import org.apache.http.impl.client.CloseableHttpClient;
import org.apache.http.impl.client.HttpClients;
import org.apache.http.message.BasicHeader;
import org.apache.http.message.BasicHttpRequest;
import org.apache.http.util.EntityUtils;
import org.apache.logging.log4j.Level;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.core.LogEvent;
import org.apache.logging.log4j.core.LoggerContext;
import org.apache.logging.log4j.core.appender.AbstractAppender;
import org.apache.logging.log4j.core.config.Configuration;
import org.apache.logging.log4j.core.config.LoggerConfig;
import org.apache.logging.log4j.core.config.Property;
import org.apache.logging.log4j.core.layout.PatternLayout;

import org.ietf.jgss.GSSException;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

import com.sun.net.httpserver.HttpServer;

import java.io.BufferedReader;
import java.io.IOException;
import java.io.InputStreamReader;
import java.io.OutputStream;
import java.io.PrintWriter;
import java.io.StringWriter;
import java.net.InetSocketAddress;
import java.net.ServerSocket;
import java.net.Socket;
import java.net.URI;
import java.nio.charset.Charset;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Protects project/metric fidelity and finite failure paths through real reader/native transport
 * boundaries. Deterministic fixtures do not certify live private-project permission or GSS crypto.
 */
@Timeout(90)
class SonarQubeSourceReaderTest {
    private static final String KEY = "example:project";
    private static final Set<String> KEYS =
            SonarQubeSource.validateMetrics(List.of("ncloc", "new_coverage"));
    private static final String PATH = "/sonarqube/api/measures/component";
    private static final String QUERY =
            "component=example%3Aproject&metricKeys=ncloc%2Cnew_coverage";
    private static final String FIRST =
            "{\"metric\":\"ncloc\",\"value\":\"42\",\"bestValue\":false}";
    private static final String SECOND =
            "{\"metric\":\"new_coverage\",\"period\":{\"value\":\"84.2\"}}";

    @Test
    void preservesOverallAndPeriodMetricsThroughHttp() throws Exception {
        List<SeaTunnelRow> rows = execute(200, envelope(FIRST + "," + SECOND), false);
        assertEquals(2, rows.size());
        assertEquals(KEY, rows.get(0).getField(0));
        assertEquals("Example project", rows.get(0).getField(1));
        assertEquals("42", rows.get(0).getField(3));
        assertEquals(false, rows.get(0).getField(4));
        assertNull(rows.get(1).getField(3));
        assertTrue(((String) rows.get(1).getField(5)).contains("\"period\":{\"value\":\"84.2\"}"));
    }

    @Test
    void acceptsEmptyAndOmittedMeasures() throws IOException {
        assertTrue(parse(envelope("")).isEmpty());
        assertEquals(1, parse(envelope(FIRST)).size());
    }

    @Test
    void rejectsMalformedWrongProjectAndNonProjectResponses() {
        assertThrows(IOException.class, () -> parse(envelope(FIRST) + "{}"));
        assertThrows(IOException.class, () -> parse(envelope(FIRST).replace(KEY, "wrong:key")));
        assertThrows(IOException.class, () -> parse(envelope(FIRST).replace("TRK", "FIL")));
        assertThrows(IOException.class, () -> parse("{\"component\":{}}"));
    }

    @Test
    void rejectsUnrequestedDuplicateAndWronglyTypedMeasurements() {
        assertThrows(IOException.class, () -> parse(envelope(FIRST + "," + FIRST)));
        assertThrows(IOException.class, () -> parse(envelope(FIRST.replace("ncloc", "issues"))));
        assertThrows(IOException.class, () -> parse(envelope(FIRST.replace("\"42\"", "42"))));
    }

    @Test
    void failsHttpErrorsAndDoesNotFollowRedirects() throws Exception {
        assertTrue(execute(302, "{}", true).isEmpty());
        assertTrue(execute(401, "{}", true).isEmpty());
    }

    @Test
    void validatesContextsMetricsAndSecrets() {
        URI uri =
                SonarQubeSource.measuresUri(
                        "https://sonar.example/sonarqube/", KEY, KEYS, "READ_TOKEN");
        assertEquals(PATH, uri.getRawPath());
        assertEquals(QUERY, uri.getRawQuery());
        assertThrows(
                IllegalArgumentException.class,
                () ->
                        SonarQubeSource.measuresUri(
                                "https://sonar.example/segment/../", KEY, KEYS, null));
        assertThrows(
                IllegalArgumentException.class,
                () ->
                        SonarQubeSource.measuresUri(
                                "http://localhost/sonarqube", KEY, KEYS, "READ_TOKEN"));
        assertThrows(
                IllegalArgumentException.class,
                () -> SonarQubeSource.measuresUri("https://name@sonar.example", KEY, KEYS, null));
        assertThrows(
                IllegalArgumentException.class,
                () ->
                        SonarQubeSource.measuresUri(
                                "https://sonar.example", "x&metricKeys=coverage", KEYS, null));
        assertThrows(
                IllegalArgumentException.class,
                () -> SonarQubeSource.validateMetrics(List.of("ncloc", "ncloc")));
    }

    @Test
    void doesNotSilentlyFallBackToAnonymousIfConfiguredSecretIsMissing() {
        String missing = "__SONARQUBE_EMBEDDED_TEST_ABSENT_TOKEN_298561__";
        URI uri = SonarQubeSource.measuresUri("https://sonar.example", KEY, KEYS, missing);
        try (SonarQubeSourceReader reader =
                new SonarQubeSourceReader(uri, KEY, KEYS, missing, null)) {
            assertThrows(IOException.class, reader::open);
        } catch (IOException e) {
            throw new AssertionError(e);
        }
    }

    /**
     * Owns each response's symbol roots without changing native payload/encoding semantics. This
     * checks compatibility, not cross-job cache residency or an OOM/GC outcome.
     */
    @Test
    void responseOwnedParserPreservesLongNamesAndBom() throws IOException {
        String name = "k".repeat(128 * 1024);
        String measure = FIRST.substring(0, FIRST.length() - 1) + ",\"" + name + "\":\"雪🦊\"}";
        String json = envelope(measure);
        for (String encoding : Arrays.asList("UTF-8", "UTF-16BE", "UTF-32LE")) {
            byte[] bytes = ("\uFEFF" + json).getBytes(Charset.forName(encoding));
            List<SeaTunnelRow> rows = SonarQubeSourceReader.parseMeasures(bytes, KEY, KEYS);
            assertEquals(1, rows.size());
            assertEquals(measure, rows.get(0).getField(5));
            assertEquals("42", rows.get(0).getField(3));
            assertEquals(false, rows.get(0).getField(4));
        }
        byte[] malformed = envelope(FIRST).getBytes(StandardCharsets.UTF_8);
        malformed[envelope(FIRST).indexOf("42")] = (byte) 0xFF;
        IOException failure =
                assertThrows(
                        IOException.class,
                        () -> SonarQubeSourceReader.parseMeasures(malformed, KEY, KEYS));
        assertNull(failure.getCause());
    }

    /**
     * Uses real polling for one-row handoff, tail cancellation and null-state whole-read replay.
     * Waiting between accepted rows must not spend an already completed fetch/decode budget.
     */
    @Test
    void preparedRowsYieldAndNullStateReplaysTheWholeRead() throws Exception {
        HttpServer server = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
        AtomicInteger requests = new AtomicInteger();
        AtomicReference<String> response = new AtomicReference<>(envelope(FIRST + "," + SECOND));
        server.createContext(
                PATH,
                exchange -> {
                    requests.incrementAndGet();
                    byte[] body = response.get().getBytes(StandardCharsets.UTF_8);
                    exchange.sendResponseHeaders(200, body.length);
                    try (OutputStream output = exchange.getResponseBody()) {
                        output.write(body);
                    }
                });
        server.start();
        try {
            URI endpoint =
                    SonarQubeSource.measuresUri(
                            "http://127.0.0.1:" + server.getAddress().getPort() + "/sonarqube",
                            KEY,
                            KEYS,
                            null);
            List<SeaTunnelRow> original = new ArrayList<>();
            AtomicBoolean done = new AtomicBoolean();
            List<SingleSplit> checkpoint;
            try (SonarQubeSourceReader reader =
                    new SonarQubeSourceReader(endpoint, KEY, KEYS, null, context(done), 2000)) {
                reader.open();
                Collector<SeaTunnelRow> collector = collecting(original);
                pollUntilRows(reader, collector, original, 1);
                assertEquals(1, original.size());
                checkpoint = reader.snapshotState(1);
                assertNull(checkpoint.get(0).getState());
                Thread.sleep(2100);
                reader.pollNext(collector);
                assertEquals(2, original.size());
                assertTrue(done.get());
                for (int i = 0; i < 3; i++) {
                    reader.pollNext(collector);
                }
                assertEquals(1, requests.get());
            }
            List<SeaTunnelRow> replay = new ArrayList<>();
            AtomicBoolean restored = new AtomicBoolean();
            try (SonarQubeSourceReader reader =
                    new SonarQubeSourceReader(endpoint, KEY, KEYS, null, context(restored))) {
                reader.open();
                reader.addSplits(checkpoint);
                pollUntilFinished(reader, collecting(replay), restored);
                assertEquals(original, replay);
                assertEquals(2, requests.get());
            }
            List<SeaTunnelRow> canceled = new ArrayList<>();
            AtomicBoolean canceledDone = new AtomicBoolean();
            try (SonarQubeSourceReader reader =
                    new SonarQubeSourceReader(endpoint, KEY, KEYS, null, context(canceledDone))) {
                reader.open();
                Collector<SeaTunnelRow> collector = collecting(canceled);
                pollUntilRows(reader, collector, canceled, 1);
                reader.cancel();
                reader.pollNext(collector);
                assertEquals(1, canceled.size());
                assertFalse(canceledDone.get());
                assertEquals(3, requests.get());
            }
            response.set(envelope(""));
            List<SeaTunnelRow> empty = new ArrayList<>();
            AtomicBoolean emptyDone = new AtomicBoolean();
            try (SonarQubeSourceReader reader =
                    new SonarQubeSourceReader(endpoint, KEY, KEYS, null, context(emptyDone))) {
                reader.open();
                pollUntilFinished(reader, collecting(empty), emptyDone);
                reader.pollNext(collecting(empty));
                assertTrue(empty.isEmpty());
                assertEquals(4, requests.get());
            }
        } finally {
            server.stop(0);
        }
    }

    /**
     * A progressing response expires on elapsed time and a held request leaves the actual collector
     * monitor available. Cancellation aborts I/O without accepting a late row or reporting EOF.
     */
    @Test
    void deadlineAndHeldCancellationKeepCheckpointPollingResponsive() throws Exception {
        HttpServer server = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
        AtomicBoolean trickle = new AtomicBoolean(true);
        CountDownLatch entered = new CountDownLatch(1);
        CountDownLatch release = new CountDownLatch(1);
        CountDownLatch trickleDisconnected = new CountDownLatch(1);
        CountDownLatch heldDisconnected = new CountDownLatch(1);
        server.createContext(
                PATH,
                exchange -> {
                    boolean progressing = trickle.get();
                    exchange.sendResponseHeaders(200, 0);
                    try (OutputStream output = exchange.getResponseBody()) {
                        if (progressing) {
                            for (byte b : envelope(FIRST).getBytes(StandardCharsets.UTF_8)) {
                                output.write(b);
                                output.flush();
                                Thread.sleep(20);
                            }
                        } else {
                            output.write('{');
                            output.flush();
                            entered.countDown();
                            while (!release.await(20, TimeUnit.MILLISECONDS)) {
                                output.write(' ');
                                output.flush();
                            }
                            output.write(
                                    envelope(FIRST).substring(1).getBytes(StandardCharsets.UTF_8));
                        }
                    } catch (IOException expected) {
                        (progressing ? trickleDisconnected : heldDisconnected).countDown();
                    } catch (InterruptedException error) {
                        Thread.currentThread().interrupt();
                    }
                });
        ExecutorService polling = Executors.newSingleThreadExecutor();
        server.start();
        try {
            URI endpoint =
                    SonarQubeSource.measuresUri(
                            "http://127.0.0.1:" + server.getAddress().getPort() + "/sonarqube",
                            KEY,
                            KEYS,
                            null);
            List<SeaTunnelRow> rows = new ArrayList<>();
            AtomicBoolean done = new AtomicBoolean();
            try (SonarQubeSourceReader reader =
                    new SonarQubeSourceReader(endpoint, KEY, KEYS, null, context(done), 1000)) {
                reader.open();
                IOException deadline =
                        assertThrows(
                                IOException.class,
                                () -> pollUntilFinished(reader, collecting(rows), done));
                assertTrue(deadline.getMessage().contains("deadline exceeded"));
                assertNull(deadline.getCause());
                assertTrue(rows.isEmpty());
                assertFalse(done.get());
            }
            assertTrue(trickleDisconnected.await(5, TimeUnit.SECONDS));
            trickle.set(false);
            try (SonarQubeSourceReader reader =
                    new SonarQubeSourceReader(endpoint, KEY, KEYS, null, context(done), 10000)) {
                reader.open();
                Collector<SeaTunnelRow> collector = collecting(rows);
                polling.submit(
                                () -> {
                                    reader.pollNext(collector);
                                    return null;
                                })
                        .get(2, TimeUnit.SECONDS);
                assertTrue(entered.await(5, TimeUnit.SECONDS));
                polling.submit(
                                () -> {
                                    synchronized (collector.getCheckpointLock()) {
                                        assertNull(reader.snapshotState(2).get(0).getState());
                                    }
                                    return null;
                                })
                        .get(2, TimeUnit.SECONDS);
                reader.cancel();
                assertTrue(heldDisconnected.await(5, TimeUnit.SECONDS));
                reader.pollNext(collector);
                assertTrue(rows.isEmpty());
                assertFalse(done.get());
            }

        } finally {
            release.countDown();
            server.stop(0);
            polling.shutdownNow();
            assertTrue(polling.awaitTermination(5, TimeUnit.SECONDS));
        }
    }

    /**
     * Positive-control native diagnostics remain active while dedicated Bearer/report and malformed
     * protocol paths retain exact results without disclosing private messages or Throwable graphs.
     */
    @Test
    void nativeDiagnosticsProtectBearerReportAndProtocolFailures() throws Exception {
        String token = "sonar-private-bearer-sentinel";
        String report = "sonar-private-report-sentinel";
        String marker = "sonar-private-protocol-sentinel";
        String password = "sonar-private-auth-password";
        String realm = "sonar-private-auth-challenge";
        String gssChallenge = "sonar-private-gss-challenge";
        String gssToken = "sonar-private-gss-token";
        try (DiagnosticCapture capture = new DiagnosticCapture()) {
            assertTrue(LogFactory.getLog("org.apache.http.headers").isDebugEnabled());
            assertTrue(LogFactory.getLog("org.apache.http.wire").isDebugEnabled());
            HttpServer server = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
            AtomicReference<String> authorization = new AtomicReference<>();
            List<String> cookies = new CopyOnWriteArrayList<>();
            server.createContext(
                    PATH,
                    exchange -> {
                        authorization.set(exchange.getRequestHeaders().getFirst("Authorization"));
                        cookies.add(
                                String.valueOf(exchange.getRequestHeaders().getFirst("Cookie")));
                        exchange.getResponseHeaders()
                                .add("Set-Cookie", "private=" + marker + "; Path=/");
                        byte[] body =
                                envelope(FIRST)
                                        .replace("Example project", report)
                                        .getBytes(StandardCharsets.UTF_8);
                        exchange.sendResponseHeaders(200, body.length);
                        try (OutputStream output = exchange.getResponseBody()) {
                            output.write(body);
                        }
                    });
            server.createContext(
                    "/control",
                    exchange -> {
                        exchange.getResponseHeaders()
                                .add("X-Diagnostic-Control", "sonar-public-native-header-control");
                        byte[] body =
                                "sonar-public-native-debug-control"
                                        .getBytes(StandardCharsets.UTF_8);
                        exchange.sendResponseHeaders(200, body.length);
                        try (OutputStream output = exchange.getResponseBody()) {
                            output.write(body);
                        }
                    });
            server.start();
            try {
                String origin = "http://127.0.0.1:" + server.getAddress().getPort();
                try (CloseableHttpClient nativeControl = HttpClients.createDefault();
                        CloseableHttpResponse response =
                                nativeControl.execute(new HttpGet(origin + "/control"))) {
                    assertEquals(
                            "sonar-public-native-debug-control",
                            EntityUtils.toString(response.getEntity(), StandardCharsets.UTF_8));
                }
                assertTrue(
                        String.join("\n", capture.messages)
                                .contains("sonar-public-native-debug-control"));
                assertTrue(
                        String.join("\n", capture.messages)
                                .contains("sonar-public-native-header-control"));
                // Only this transport component fixture supplies a synthetic header over loopback;
                // the public Source's unchanged token_env HTTPS guard is covered by its old tests.
                try (CloseableHttpClient client = SonarQubeHttpClient.create(3000)) {
                    for (int i = 0; i < 2; i++) {
                        HttpGet request = new HttpGet(origin + PATH);
                        request.setHeader("Authorization", "Bearer " + token);
                        try (CloseableHttpResponse response = client.execute(request)) {
                            byte[] bytes =
                                    response.getEntity()
                                            .getContent()
                                            .readNBytes(2 * 1024 * 1024 + 1);
                            assertEquals(
                                    report,
                                    SonarQubeSourceReader.parseMeasures(bytes, KEY, KEYS)
                                            .get(0)
                                            .getField(1));
                        }
                    }
                }
                assertEquals("Bearer " + token, authorization.get());
                assertEquals(
                        Arrays.asList("null", "null"),
                        cookies,
                        "original cookie-disabled policy remains");
            } finally {
                server.stop(0);
            }
            assertSafeRawFailure("HTTP/1.1 invalid " + marker + "\r\n\r\n", marker);
            assertSafeRawFailure(
                    "HTTP/1.1 200 OK\r\nTransfer-Encoding: chunked\r\n\r\n" + marker + "\r\n",
                    marker);
            assertSafeRawFailure(
                    "HTTP/1.1 200 OK\r\nX-Private: " + marker.repeat(1024) + "\r\n\r\n", marker);
            for (boolean proxy : new boolean[] {false, true}) {
                assertNativeAuthentication(proxy, password, realm);
                assertGssEnvelope(proxy, false, gssChallenge, gssToken);
                assertGssEnvelope(proxy, true, gssChallenge, gssToken);
            }
            assertProxyRefusalAdmission(marker);
            String messages = String.join("\n", capture.messages);
            String thrown = String.join("\n", capture.throwables);
            assertTrue(
                    messages.contains("Connection request:"),
                    "ordinary native metadata diagnostics stay enabled");
            for (String secret :
                    Arrays.asList(
                            token,
                            report,
                            marker,
                            password,
                            realm,
                            gssChallenge,
                            gssToken,
                            "gss-fixture-password",
                            "proxy-password",
                            Base64.encodeBase64String(
                                    ("sonar-auth-user:" + password)
                                            .getBytes(StandardCharsets.ISO_8859_1)),
                            Base64.encodeBase64String(
                                    gssChallenge.getBytes(StandardCharsets.UTF_8)),
                            Base64.encodeBase64String(gssToken.getBytes(StandardCharsets.UTF_8)))) {
                assertFalse(messages.contains(secret), "private native diagnostic message");
                assertFalse(
                        thrown.contains(secret),
                        "private formatted Throwable/cause/suppressed diagnostic");
            }
        }
    }

    private static List<SeaTunnelRow> execute(int status, String response, boolean expectError)
            throws Exception {
        HttpServer server = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
        AtomicReference<String> rawQuery = new AtomicReference<>();
        AtomicBoolean redirected = new AtomicBoolean();
        server.createContext(
                PATH,
                exchange -> {
                    rawQuery.set(exchange.getRequestURI().getRawQuery());
                    exchange.getResponseHeaders().set("Location", "/elsewhere");
                    byte[] data = response.getBytes(StandardCharsets.UTF_8);
                    exchange.sendResponseHeaders(status, data.length);
                    try (OutputStream out = exchange.getResponseBody()) {
                        out.write(data);
                    }
                });
        server.createContext(
                "/elsewhere",
                exchange -> {
                    redirected.set(true);
                    exchange.sendResponseHeaders(200, -1);
                    exchange.close();
                });
        server.start();
        AtomicBoolean finished = new AtomicBoolean();
        List<SeaTunnelRow> rows = new ArrayList<>();
        SingleSplitReaderContext context =
                new SingleSplitReaderContext(null) {
                    @Override
                    public void signalNoMoreElement() {
                        finished.set(true);
                    }
                };
        try {
            URI uri =
                    SonarQubeSource.measuresUri(
                            "http://127.0.0.1:" + server.getAddress().getPort() + "/sonarqube",
                            KEY,
                            KEYS,
                            null);
            try (SonarQubeSourceReader reader =
                    new SonarQubeSourceReader(uri, KEY, KEYS, null, context)) {
                reader.open();
                Collector<SeaTunnelRow> collector =
                        new Collector<SeaTunnelRow>() {
                            @Override
                            public void collect(SeaTunnelRow record) {
                                rows.add(record);
                            }

                            @Override
                            public Object getCheckpointLock() {
                                return this;
                            }
                        };
                if (expectError) {
                    IOException error =
                            assertThrows(
                                    IOException.class,
                                    () -> pollUntilFinished(reader, collector, finished));
                    assertTrue(error.getMessage().endsWith("HTTP " + status));
                } else {
                    pollUntilFinished(reader, collector, finished);
                }
            }
            assertEquals(QUERY, rawQuery.get());
            assertFalse(redirected.get());
            assertEquals(!expectError, finished.get());
            return rows;
        } finally {
            server.stop(0);
        }
    }

    private static String envelope(String measures) {
        return "{\"component\":{\"key\":\""
                + KEY
                + "\",\"name\":\"Example project\",\"qualifier\":\"TRK\",\"measures\":["
                + measures
                + "]}}";
    }

    private static List<SeaTunnelRow> parse(String response) throws IOException {
        return SonarQubeSourceReader.parseMeasures(
                response.getBytes(StandardCharsets.UTF_8), KEY, KEYS);
    }

    private static SingleSplitReaderContext context(AtomicBoolean done) {
        return new SingleSplitReaderContext(null) {
            @Override
            public void signalNoMoreElement() {
                done.set(true);
            }
        };
    }

    private static Collector<SeaTunnelRow> collecting(List<SeaTunnelRow> rows) {
        return new Collector<SeaTunnelRow>() {
            @Override
            public void collect(SeaTunnelRow row) {
                rows.add(row);
            }

            @Override
            public Object getCheckpointLock() {
                return this;
            }
        };
    }

    private static void pollUntilFinished(
            SonarQubeSourceReader reader, Collector<SeaTunnelRow> output, AtomicBoolean finished)
            throws IOException {
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(10);
        while (!finished.get()) {
            assertTrue(System.nanoTime() < deadline, "reader did not signal terminal completion");
            reader.pollNext(output);
            pause();
        }
    }

    private static void pollUntilRows(
            SonarQubeSourceReader reader,
            Collector<SeaTunnelRow> output,
            List<SeaTunnelRow> rows,
            int count)
            throws IOException {
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(10);
        while (rows.size() < count) {
            assertTrue(
                    System.nanoTime() < deadline,
                    "reader did not produce the expected fixture rows");
            reader.pollNext(output);
            pause();
        }
    }

    private static void pause() throws IOException {
        try {
            Thread.sleep(1);
        } catch (InterruptedException error) {
            Thread.currentThread().interrupt();
            throw new IOException("fixture polling interrupted");
        }
    }

    private static void assertSafeRawFailure(String response, String marker) throws Exception {
        ExecutorService peer = Executors.newSingleThreadExecutor();
        try (ServerSocket server = new ServerSocket(0, 1)) {
            Future<?> reply =
                    peer.submit(
                            () -> {
                                try (Socket socket = server.accept()) {
                                    readRequestHeaders(socket);
                                    socket.getOutputStream()
                                            .write(response.getBytes(StandardCharsets.UTF_8));
                                    socket.getOutputStream().flush();
                                } catch (IOException ignored) {
                                    // The owned reader may abort before a rejected header/body
                                    // finishes.
                                }
                            });
            URI endpoint =
                    SonarQubeSource.measuresUri(
                            "http://127.0.0.1:" + server.getLocalPort() + "/sonarqube",
                            KEY,
                            KEYS,
                            null);
            AtomicBoolean done = new AtomicBoolean();
            List<SeaTunnelRow> rows = new ArrayList<>();
            try (SonarQubeSourceReader reader =
                    new SonarQubeSourceReader(endpoint, KEY, KEYS, null, context(done), 5000)) {
                reader.open();
                IOException failure =
                        assertThrows(
                                IOException.class,
                                () -> pollUntilFinished(reader, collecting(rows), done));
                assertNull(failure.getCause());
                assertFalse(throwableText(failure).contains(marker));
                assertTrue(rows.isEmpty());
                assertFalse(done.get());
            }
            reply.get(5, TimeUnit.SECONDS);
        } finally {
            peer.shutdownNow();
            assertTrue(peer.awaitTermination(5, TimeUnit.SECONDS));
        }
    }

    private static void readRequestHeaders(Socket socket) throws IOException {
        BufferedReader input =
                new BufferedReader(
                        new InputStreamReader(socket.getInputStream(), StandardCharsets.US_ASCII));
        String line;
        while ((line = input.readLine()) != null && !line.isEmpty()) {
            // Fixtures consume only the finite request sent by their owned native client.
        }
    }

    private static String throwableText(Throwable failure) {
        StringWriter text = new StringWriter();
        failure.printStackTrace(new PrintWriter(text));
        return text.toString();
    }

    /*
     * Exercises native target/proxy Basic challenge callbacks with real loopback exchanges and
     * fixture credentials, without changing the JVM Authenticator or ProxySelector.
     */
    private static void assertNativeAuthentication(boolean proxy, String password, String realm)
            throws Exception {
        HttpServer server = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
        List<String> authorization = new CopyOnWriteArrayList<>();
        String name = proxy ? "Proxy-Authorization" : "Authorization";
        String expected =
                "Basic "
                        + Base64.encodeBase64String(
                                ("sonar-auth-user:" + password)
                                        .getBytes(StandardCharsets.ISO_8859_1));
        server.createContext(
                "/",
                exchange -> {
                    String actual = exchange.getRequestHeaders().getFirst(name);
                    authorization.add(String.valueOf(actual));
                    byte[] body = envelope(FIRST).getBytes(StandardCharsets.UTF_8);
                    if (!expected.equals(actual)) {
                        exchange.getResponseHeaders()
                                .add(
                                        proxy ? "Proxy-Authenticate" : "WWW-Authenticate",
                                        "Basic realm=\"" + realm + "\"");
                        exchange.sendResponseHeaders(proxy ? 407 : 401, -1);
                    } else {
                        exchange.sendResponseHeaders(200, body.length);
                        try (OutputStream output = exchange.getResponseBody()) {
                            output.write(body);
                        }
                    }
                    exchange.close();
                });
        server.start();
        try {
            BasicCredentialsProvider credentials = new BasicCredentialsProvider();
            credentials.setCredentials(
                    AuthScope.ANY, new UsernamePasswordCredentials("sonar-auth-user", password));
            HttpHost route = new HttpHost("127.0.0.1", server.getAddress().getPort());
            try (CloseableHttpClient client =
                    SonarQubeHttpClient.create(
                            3000,
                            builder -> {
                                builder.setDefaultCredentialsProvider(credentials);
                                if (proxy) {
                                    builder.setProxy(route);
                                }
                            })) {
                URI target =
                        proxy
                                ? URI.create("http://sonar-auth-target.invalid/sonarqube")
                                : URI.create(
                                        "http://127.0.0.1:"
                                                + server.getAddress().getPort()
                                                + "/sonarqube");
                try (CloseableHttpResponse response = client.execute(new HttpGet(target))) {
                    assertEquals(200, response.getStatusLine().getStatusCode());
                    assertEquals(
                            envelope(FIRST),
                            EntityUtils.toString(response.getEntity(), StandardCharsets.UTF_8));
                }
                assertEquals(Arrays.asList("null", expected), authorization);
            }
        } finally {
            server.stop(0);
        }
    }

    /*
     * Missing terminal chunks distinguish pre-reader admission from native buffering/407 drain.
     * Owned clients close before workers are joined; the modest body is not an OOM probe.
     */
    private static void assertProxyRefusalAdmission(String marker) throws Exception {
        for (int mode = 0; mode < 3; mode++) {
            final int scenario = mode;
            CountDownLatch release = new CountDownLatch(1);
            CountDownLatch sentHeaders = new CountDownLatch(1);
            ExecutorService operations = Executors.newFixedThreadPool(2);
            try (ServerSocket proxy = new ServerSocket(0, 1)) {
                Future<?> peer =
                        operations.submit(
                                () -> {
                                    try (Socket socket = proxy.accept()) {
                                        BufferedReader input =
                                                new BufferedReader(
                                                        new InputStreamReader(
                                                                socket.getInputStream(),
                                                                StandardCharsets.US_ASCII));
                                        assertTrue(
                                                input.readLine()
                                                        .startsWith(
                                                                "CONNECT sonar-refusal.invalid:443 "));
                                        String line;
                                        while ((line = input.readLine()) != null
                                                && !line.isEmpty()) {}
                                        OutputStream output = socket.getOutputStream();
                                        // A reusable 407 makes HttpClient drain the challenge body.
                                        // Closing would cause a second CONNECT to this
                                        // single-request peer.
                                        String headers =
                                                "HTTP/1.1 "
                                                        + (scenario == 1 ? "407 " : "403 ")
                                                        + marker
                                                        + "\r\n"
                                                        + (scenario == 2
                                                                ? "Content-Length: 3145728\r\n"
                                                                : "Transfer-Encoding: chunked\r\n")
                                                        + (scenario == 1
                                                                ? "Proxy-Authenticate: Basic realm=\""
                                                                        + marker
                                                                        + "\"\r\n"
                                                                : "")
                                                        + (scenario == 1
                                                                ? "Connection: keep-alive\r\n\r\n"
                                                                : "Connection: close\r\n\r\n");
                                        output.write(headers.getBytes(StandardCharsets.US_ASCII));
                                        output.flush();
                                        sentHeaders.countDown();
                                        if (scenario != 2) {
                                            byte[] body = new byte[2 * 1024 * 1024 + 1];
                                            Arrays.fill(body, (byte) 'x');
                                            output.write(
                                                    (Integer.toHexString(body.length) + "\r\n")
                                                            .getBytes(StandardCharsets.US_ASCII));
                                            output.write(body);
                                            output.flush();
                                        }
                                        release.await(10, TimeUnit.SECONDS);
                                        if (scenario != 2) {
                                            output.write(
                                                    "\r\n0\r\n\r\n"
                                                            .getBytes(StandardCharsets.US_ASCII));
                                        }
                                    } catch (IOException expected) {
                                        // Admission aborts before native buffering/authentication
                                        // cleanup can drain.
                                    } catch (InterruptedException error) {
                                        Thread.currentThread().interrupt();
                                    }
                                });
                BasicCredentialsProvider credentials = new BasicCredentialsProvider();
                credentials.setCredentials(
                        AuthScope.ANY,
                        new UsernamePasswordCredentials("proxy-user", "proxy-password"));
                CloseableHttpClient client =
                        SonarQubeHttpClient.create(
                                30000,
                                builder ->
                                        builder.setProxy(
                                                        new HttpHost(
                                                                "127.0.0.1", proxy.getLocalPort()))
                                                .setDefaultCredentialsProvider(credentials));
                try {
                    Future<?> request =
                            operations.submit(
                                    () -> {
                                        try (CloseableHttpResponse ignored =
                                                client.execute(
                                                        new HttpGet(
                                                                "https://sonar-refusal.invalid/"))) {
                                            return null;
                                        }
                                    });
                    assertTrue(sentHeaders.await(5, TimeUnit.SECONDS));
                    ExecutionException failure =
                            assertThrows(
                                    ExecutionException.class,
                                    () -> request.get(5, TimeUnit.SECONDS));
                    assertTrue(
                            failure.getCause()
                                    instanceof SonarQubeHttpClient.ProxyBodyLimitException);
                    assertFalse(throwableText(failure).contains(marker));
                    assertEquals(
                            1, release.getCount(), "cap acts before the proxy body can complete");
                } finally {
                    client.close();
                    release.countDown();
                }
                peer.get(5, TimeUnit.SECONDS);
            } finally {
                release.countDown();
                operations.shutdownNow();
                assertTrue(operations.awaitTermination(5, TimeUnit.SECONDS));
            }
        }
    }

    /**
     * Captures native messages and independently formatted Throwable/cause/suppressed output.
     * Diagnostic levels/configuration are test-local and restored completely in finally/close.
     */
    private static final class DiagnosticCapture extends AbstractAppender implements AutoCloseable {
        private static final PatternLayout THROWABLE =
                PatternLayout.newBuilder().withPattern("%throwable").build();
        private final LoggerContext logging = (LoggerContext) LogManager.getContext(false);
        private final Configuration configuration = logging.getConfiguration();
        private final List<String> categories =
                Arrays.asList("org.apache.http", "org.apache.http.headers", "org.apache.http.wire");
        private final Map<String, LoggerConfig> previous = new HashMap<>();
        private final Level previousRoot = configuration.getRootLogger().getLevel();
        private final List<String> messages = new CopyOnWriteArrayList<>();
        private final List<String> throwables = new CopyOnWriteArrayList<>();

        private DiagnosticCapture() {
            super("sonarqube-http-capture", null, null, true, Property.EMPTY_ARRAY);
            start();
            configuration.getRootLogger().setLevel(Level.DEBUG);
            configuration.getRootLogger().addAppender(this, Level.DEBUG, null);
            for (String category : categories) {
                previous.put(category, configuration.getLoggers().get(category));
                LoggerConfig diagnostic = new LoggerConfig(category, Level.DEBUG, false);
                diagnostic.addAppender(this, Level.DEBUG, null);
                configuration.removeLogger(category);
                configuration.addLogger(category, diagnostic);
            }
            logging.updateLoggers();
        }

        @Override
        public void append(LogEvent event) {
            messages.add(event.getMessage().getFormattedMessage());
            throwables.add(THROWABLE.toSerializable(event));
        }

        @Override
        public void close() {
            for (String category : categories) {
                configuration.removeLogger(category);
                if (previous.get(category) != null) {
                    configuration.addLogger(category, previous.get(category));
                }
            }
            configuration.getRootLogger().removeAppender(getName());
            configuration.getRootLogger().setLevel(previousRoot);
            logging.updateLoggers();
            stop();
        }
    }

    /*
     * Calls the actual quiet GSS envelope through native public challenge/authentication methods.
     * Only the protected cryptographic generator is controlled; this is not Kerberos acceptance.
     */
    private static void assertGssEnvelope(
            boolean proxy, boolean kerberos, String challengeText, String tokenText)
            throws Exception {
        byte[] challenge = challengeText.getBytes(StandardCharsets.UTF_8);
        byte[] token = tokenText.getBytes(StandardCharsets.UTF_8);
        Credentials credentials =
                new UsernamePasswordCredentials("gss-fixture-user", "gss-fixture-password");
        AtomicInteger generated = new AtomicInteger();
        AuthSchemeBase scheme;
        if (kerberos) {
            scheme =
                    new SonarQubeHttpClient.QuietKerberos() {
                        @Override
                        protected byte[] generateToken(
                                byte[] input, String server, Credentials supplied) {
                            assertArrayEquals(challenge, input);
                            assertSame(credentials, supplied);
                            assertFalse(server.isEmpty());
                            assertFalse(server.contains(":"), "Native default strips the port");
                            generated.incrementAndGet();
                            return token;
                        }
                    };
        } else {
            scheme =
                    new SonarQubeHttpClient.QuietSpnego() {
                        @Override
                        protected byte[] generateToken(
                                byte[] input, String server, Credentials supplied) {
                            assertArrayEquals(challenge, input);
                            assertSame(credentials, supplied);
                            assertFalse(server.isEmpty());
                            assertFalse(server.contains(":"), "Native default strips the port");
                            generated.incrementAndGet();
                            return token;
                        }
                    };
        }
        BasicHttpRequest request = new BasicHttpRequest("GET", "/sonarqube/api/measures/component");
        assertFalse(scheme.isComplete());
        assertThrows(
                AuthenticationException.class, () -> scheme.authenticate(credentials, request));
        Header header =
                new BasicHeader(
                        proxy ? "Proxy-Authenticate" : "WWW-Authenticate",
                        scheme.getSchemeName() + " " + Base64.encodeBase64String(challenge));
        scheme.processChallenge(header);
        assertFalse(scheme.isComplete());
        HttpClientContext context = HttpClientContext.create();
        context.setAttribute(
                HttpClientContext.HTTP_ROUTE,
                new HttpRoute(
                        new HttpHost("localhost", 9876),
                        null,
                        new HttpHost("localhost", 8765),
                        false));
        Header response = scheme.authenticate(credentials, request, context);
        assertEquals(proxy ? "Proxy-Authorization" : "Authorization", response.getName());
        assertEquals("Negotiate " + Base64.encodeBase64String(token), response.getValue());
        assertTrue(scheme.isComplete());
        assertEquals(response.getValue(), scheme.authenticate(credentials, request).getValue());
        assertEquals(1, generated.get());
        scheme.processChallenge(header);
        assertTrue(scheme.isComplete());
        AuthenticationException rejected =
                assertThrows(
                        AuthenticationException.class,
                        () -> scheme.authenticate(credentials, request, context));
        assertNull(rejected.getCause());
        assertFalse(rejected.getMessage().contains(challengeText));
        assertFalse(rejected.getMessage().contains(tokenText));
        for (int major : new int[] {GSSException.NO_CRED, GSSException.DEFECTIVE_TOKEN}) {
            SonarQubeHttpClient.QuietSpnego failing =
                    new SonarQubeHttpClient.QuietSpnego() {
                        @Override
                        protected byte[] generateToken(
                                byte[] input, String server, Credentials supplied)
                                throws GSSException {
                            throw new GSSException(major, -1, tokenText);
                        }
                    };
            failing.processChallenge(
                    new BasicHeader(
                            "WWW-Authenticate",
                            "Negotiate " + Base64.encodeBase64String(challenge)));
            AuthenticationException failure =
                    assertThrows(
                            AuthenticationException.class,
                            () -> failing.authenticate(credentials, request, context));
            assertEquals(
                    major == GSSException.NO_CRED, failure instanceof InvalidCredentialsException);
            assertTrue(failing.isComplete());
            assertNull(failure.getCause());
            assertFalse(failure.getMessage().contains(tokenText));
        }
    }
}
