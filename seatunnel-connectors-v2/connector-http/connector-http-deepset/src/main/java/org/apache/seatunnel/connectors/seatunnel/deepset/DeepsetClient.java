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
package org.apache.seatunnel.connectors.seatunnel.deepset;

import org.apache.seatunnel.shade.com.fasterxml.jackson.databind.JsonNode;

import okhttp3.Call;
import okhttp3.ConnectionPool;
import okhttp3.HttpUrl;
import okhttp3.MediaType;
import okhttp3.MultipartBody;
import okhttp3.OkHttpClient;
import okhttp3.Request;
import okhttp3.RequestBody;
import okhttp3.Response;
import okhttp3.ResponseBody;

import javax.net.ssl.SSLContext;
import javax.net.ssl.SSLException;
import javax.net.ssl.SSLHandshakeException;
import javax.net.ssl.SSLPeerUnverifiedException;
import javax.net.ssl.TrustManager;
import javax.net.ssl.TrustManagerFactory;
import javax.net.ssl.X509TrustManager;

import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.InputStream;
import java.net.Proxy;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.security.GeneralSecurityException;
import java.security.KeyStore;
import java.security.cert.Certificate;
import java.security.cert.CertificateFactory;
import java.time.DateTimeException;
import java.time.Duration;
import java.time.Instant;
import java.time.ZonedDateTime;
import java.time.format.DateTimeFormatter;
import java.util.Collection;
import java.util.List;
import java.util.Locale;
import java.util.concurrent.TimeUnit;
import java.util.regex.Pattern;

/**
 * Performs bounded native multipart uploads and read-only receipt reconciliation.
 *
 * <p>Only GET operations retry. A failed response from a dispatched upload leaves its native
 * outcome uncertain, so the client reports failure instead of resending it.
 */
final class DeepsetClient implements AutoCloseable {
    private static final int MAX_PEM_BYTES = 65536;
    private static final String UPLOAD = "upload";
    private static final String LOOKUP = "file lookup";
    private static final String WORKSPACE = "workspace check";
    private static final Pattern UUID_PATTERN =
            Pattern.compile(
                    "[0-9a-fA-F]{8}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{12}");
    private final DeepsetConfig options;
    private final HttpUrl origin;
    private final OkHttpClient client;

    // The same monitor binds close to the active call.
    private Call running;
    private boolean closed;

    DeepsetClient(DeepsetConfig options) throws DeepsetWriteException {
        this.options = options;
        origin = HttpUrl.get(options.origin);
        OkHttpClient.Builder builder =
                new OkHttpClient.Builder()
                        .proxy(Proxy.NO_PROXY)
                        .followRedirects(false)
                        .followSslRedirects(false)
                        .retryOnConnectionFailure(false)
                        .connectionPool(new ConnectionPool(1, 20L, TimeUnit.SECONDS))
                        .connectTimeout(options.timeout, TimeUnit.MILLISECONDS)
                        .readTimeout(options.timeout, TimeUnit.MILLISECONDS)
                        .callTimeout(options.timeout, TimeUnit.MILLISECONDS)
                        .addNetworkInterceptor(
                                chain -> {
                                    Response response = chain.proceed(chain.request());
                                    String retry = response.header("Retry-After");
                                    // The library reissues 503/zero even with connection retries
                                    // disabled.
                                    if (response.code() == 503
                                            && retry != null
                                            && retry.matches("0+")) {
                                        List<String> values = response.headers("Retry-After");
                                        Response.Builder bounded =
                                                response.newBuilder().removeHeader("Retry-After");
                                        if (values.size() > 1) {
                                            // Preserve malformed timing while preventing the
                                            // implicit follow-up.
                                            bounded.header(
                                                    "Retry-After", String.join(", ", values));
                                        }
                                        return bounded.build();
                                    }
                                    return response;
                                });
        if (options.trustCertificate != null) {
            loadTrust(builder);
        }
        client = builder.build();
    }

    String workspaceId() throws IOException {
        JsonNode ws = read(workspace().build(), WORKSPACE);
        if (!options.workspace.equals(ws.path("name").textValue())) {
            throw DeepsetWriteException.failure(
                    WORKSPACE, "provider did not confirm the requested workspace");
        }
        return uuid(ws.path("workspace_id"), WORKSPACE);
    }

    JsonNode findOwned(DeepsetDocument document) throws IOException {
        HttpUrl target =
                files().addQueryParameter("name", document.name)
                        .addQueryParameter("limit", "2")
                        .build();
        JsonNode result = read(target, LOOKUP);
        JsonNode data = result.path("data");
        JsonNode more = result.path("has_more");
        JsonNode total = result.path("total");
        if (!data.isArray()
                || !more.isBoolean()
                || more.booleanValue()
                || !total.isIntegralNumber()
                || !total.canConvertToInt()
                || total.intValue() != data.size()
                || data.size() > 1) {
            throw DeepsetWriteException.failure(
                    LOOKUP, "could not prove a unique complete file match");
        }
        if (data.isEmpty()) {
            return null;
        }
        JsonNode entry = data.get(0);
        if (!document.name.equals(entry.path("name").textValue())
                || !document.owner.equals(
                        entry.path("meta").path(DeepsetDocument.OWNER_FIELD).textValue())) {
            throw DeepsetWriteException.failure(
                    LOOKUP, "existing file does not match the namespace and document identity");
        }
        uuid(entry.path("file_id"), LOOKUP);
        String fingerprint = entry.path("meta").path(DeepsetDocument.FINGERPRINT_FIELD).textValue();
        if (fingerprint == null || !fingerprint.matches("[0-9a-f]{64}")) {
            throw DeepsetWriteException.failure(
                    LOOKUP, "existing file lacks a valid revision marker");
        }
        if (!entry.path("size").isIntegralNumber()
                || !entry.path("size").canConvertToLong()
                || entry.path("size").longValue() < 0L) {
            throw DeepsetWriteException.failure(LOOKUP, "invalid file size in provider lookup");
        }
        return entry;
    }

    /**
     * Sends one native upload and confirms its receipt.
     *
     * <p>A false result means the provider explicitly rejected the request as a name conflict.
     */
    boolean upload(DeepsetDocument document) throws IOException {
        RequestBody markdown =
                RequestBody.create(
                        document.contents, MediaType.get("text/markdown; charset=utf-8"));
        MultipartBody body =
                new MultipartBody.Builder()
                        .setType(MultipartBody.FORM)
                        .addFormDataPart("meta", document.metadata)
                        .addFormDataPart("file", document.name, markdown)
                        .build();
        HttpUrl url = files().addQueryParameter("write_mode", options.mode.nativeMode).build();
        Request request = request(url).post(body).build();
        long expires = deadline();
        Call call = begin(request, UPLOAD, expires);
        try (Response response = call.execute()) {
            int status = response.code();
            if (status == 409) {
                return false;
            }
            if (status != 201) {
                if ((status >= 200 && status < 300)
                        || status == 408
                        || status == 429
                        || status >= 500) {
                    throw unknown("provider returned HTTP " + status);
                }
                throw DeepsetWriteException.failure(UPLOAD, "provider returned HTTP " + status);
            }
            try {
                JsonNode result = DeepsetJson.root(readBody(response, UPLOAD), UPLOAD);
                uuid(result.path("file_id"), UPLOAD);
                checkDeadline(UPLOAD, expires);
            } catch (IOException invalid) {
                throw unknown("provider receipt was missing, invalid or incomplete");
            }
            return true;
        } catch (DeepsetWriteException failure) {
            throw failure;
        } catch (SSLHandshakeException | SSLPeerUnverifiedException failure) {
            throw DeepsetWriteException.failure(
                    UPLOAD, "TLS certificate or hostname validation failed");
        } catch (IOException failure) {
            throw unknown("HTTPS upload did not return a complete response");
        } finally {
            released(call);
        }
    }

    private JsonNode read(HttpUrl target, String operation) throws IOException {
        Request request = request(target).get().build();
        long expires = deadline();
        String exhausted = "HTTPS read retry budget exhausted";
        for (int attempt = 0; attempt < options.readAttempts; attempt++) {
            checkDeadline(operation, expires);
            Call call = begin(request, operation, expires);
            long delay = 200L << attempt;
            try (Response response = call.execute()) {
                int status = response.code();
                if (status == 200) {
                    JsonNode result = DeepsetJson.root(readBody(response, operation), operation);
                    checkDeadline(operation, expires);
                    return result;
                }
                if (!retryable(status)) {
                    throw DeepsetWriteException.failure(
                            operation, "provider rejected the read (HTTP " + status + ")");
                }
                if (status == 429) {
                    delay = 1000L << attempt;
                }
                delay = Math.max(delay, serverDelay(response, operation));
                exhausted = "HTTP " + status + " read retry budget exhausted";
            } catch (DeepsetWriteException failure) {
                throw failure;
            } catch (SSLException failure) {
                throw DeepsetWriteException.failure(
                        operation, "TLS certificate or hostname validation failed");
            } catch (IOException failure) {
                checkDeadline(operation, expires);
                if (call.isCanceled() || Thread.currentThread().isInterrupted()) {
                    throw DeepsetWriteException.failure(operation, "HTTPS read was cancelled");
                }
            } finally {
                released(call);
            }
            if (attempt + 1 < options.readAttempts) {
                if (delay >= TimeUnit.NANOSECONDS.toMillis(expires - System.nanoTime())) {
                    throw DeepsetWriteException.failure(
                            operation, "retry delay exceeds request deadline");
                }
                waitForRetry(delay, operation);
            }
        }
        throw DeepsetWriteException.failure(operation, exhausted);
    }

    private synchronized void waitForRetry(long delay, String operation) throws IOException {
        long ready = System.nanoTime() + TimeUnit.MILLISECONDS.toNanos(delay);
        try {
            for (long remaining = ready - System.nanoTime();
                    !closed && remaining > 0;
                    remaining = ready - System.nanoTime()) {
                TimeUnit.NANOSECONDS.timedWait(this, remaining);
            }
        } catch (InterruptedException stopped) {
            Thread.currentThread().interrupt();
            throw DeepsetWriteException.failure(operation, "HTTPS read was cancelled");
        }
        if (closed) {
            throw DeepsetWriteException.failure(operation, "HTTPS read was cancelled");
        }
    }

    private Request.Builder request(HttpUrl target) {
        return new Request.Builder()
                .url(target)
                .header("Authorization", "Bearer " + options.token)
                .header("Accept", "application/json")
                .header("User-Agent", "Apache-SeaTunnel-Deepset/1.0");
    }

    private HttpUrl.Builder workspace() {
        return origin.newBuilder()
                .addPathSegments("api/v1/workspaces")
                .addPathSegment(options.workspace);
    }

    private HttpUrl.Builder files() {
        return workspace().addPathSegment("files");
    }

    private long deadline() {
        return System.nanoTime() + TimeUnit.MILLISECONDS.toNanos(options.timeout);
    }

    private static DeepsetWriteException unknown(String reason) {
        return DeepsetWriteException.failure(UPLOAD, "upload outcome is uncertain: " + reason);
    }

    private static String uuid(JsonNode node, String operation) throws DeepsetWriteException {
        String id = node.textValue();
        if (id == null || !UUID_PATTERN.matcher(id).matches()) {
            throw DeepsetWriteException.failure(
                    operation, "provider response did not include a valid UUID");
        }
        return id.toLowerCase(Locale.ROOT);
    }

    private static boolean retryable(int code) {
        return code == 408
                || code == 429
                || code == 500
                || code == 502
                || code == 503
                || code == 504;
    }

    private static long serverDelay(Response response, String operation)
            throws DeepsetWriteException {
        List<String> timing = response.headers("Retry-After");
        if (timing.isEmpty()) {
            return 0L;
        }
        if (timing.size() != 1 || timing.get(0).isEmpty() || timing.get(0).length() > 96) {
            throw DeepsetWriteException.failure(operation, "provider sent invalid retry timing");
        }
        String value = timing.get(0);
        try {
            if (value.matches("[0-9]+")) {
                return Math.multiplyExact(Long.parseLong(value), 1000L);
            }
            return until(
                    Instant.now(),
                    ZonedDateTime.parse(value, DateTimeFormatter.RFC_1123_DATE_TIME).toInstant());
        } catch (ArithmeticException | NumberFormatException overflow) {
            return Long.MAX_VALUE;
        } catch (DateTimeException invalid) {
            throw DeepsetWriteException.failure(operation, "provider sent invalid retry timing");
        }
    }

    private static long until(Instant now, Instant target) {
        Duration remaining = Duration.between(now, target);
        if (remaining.isZero() || remaining.isNegative()) {
            return 0L;
        }
        // Round up: never retry just before the advertised boundary.
        return Math.addExact(remaining.toMillis(), remaining.getNano() % 1000000 == 0 ? 0L : 1L);
    }

    private byte[] readBody(Response response, String operation) throws IOException {
        // OkHttp unwraps negotiated gzip and exposes decoded bytes to the limit below.
        String encoding = response.header("Content-Encoding");
        if (encoding != null && !"identity".equalsIgnoreCase(encoding)) {
            throw DeepsetWriteException.failure(operation, "unsupported response compression");
        }
        ResponseBody body = response.body();
        MediaType type = body == null ? null : body.contentType();
        if (type == null
                || !"application".equals(type.type())
                || !"json".equals(type.subtype())
                || (type.parameter("charset") != null
                        && !StandardCharsets.UTF_8.equals(type.charset()))) {
            throw DeepsetWriteException.failure(
                    operation, "expected Content-Type application/json with UTF-8");
        }
        if (body.contentLength() > options.responseBytes) {
            throw DeepsetWriteException.failure(operation, "response exceeds max_response_bytes");
        }
        try (InputStream source = body.byteStream();
                ByteArrayOutputStream captured = new ByteArrayOutputStream()) {
            byte[] buffer = new byte[8192];
            for (int count; (count = source.read(buffer)) >= 0; ) {
                if (count > options.responseBytes - captured.size()) {
                    throw DeepsetWriteException.failure(
                            operation, "response exceeds max_response_bytes");
                }
                captured.write(buffer, 0, count);
            }
            return captured.toByteArray();
        }
    }

    private synchronized Call begin(Request request, String operation, long deadline)
            throws DeepsetWriteException {
        if (closed) {
            throw DeepsetWriteException.failure(operation, "HTTPS request was cancelled");
        }
        running = client.newCall(request);
        running.timeout().deadlineNanoTime(deadline);
        return running;
    }

    private synchronized void released(Call call) {
        if (running == call) {
            running = null;
        }
    }

    static void checkDeadline(String operation, long deadline) throws DeepsetWriteException {
        if (System.nanoTime() - deadline >= 0L) {
            throw DeepsetWriteException.failure(operation, "request deadline exceeded");
        }
    }

    /**
     * Cancels in-flight I/O and releases this connector's private connection pool.
     *
     * <p>The JVM trust configuration and other clients are untouched.
     */
    @Override
    public synchronized void close() {
        if (!closed) {
            closed = true;
            notifyAll();
            if (running != null) {
                running.cancel();
            }
            client.connectionPool().evictAll();
            client.dispatcher().executorService().shutdownNow();
        }
    }

    private void loadTrust(OkHttpClient.Builder builder) throws DeepsetWriteException {
        try {
            Path path = Path.of(options.trustCertificate);
            if (!Files.isRegularFile(path)) {
                throw DeepsetWriteException.failure(
                        "transport", "trust_certificate is not a regular file");
            }
            byte[] pem;
            try (InputStream source = Files.newInputStream(path)) {
                pem = source.readNBytes(MAX_PEM_BYTES + 1);
            }
            if (pem.length == 0 || pem.length > MAX_PEM_BYTES) {
                throw DeepsetWriteException.failure(
                        "transport", "trust_certificate has an invalid size");
            }
            Collection<? extends Certificate> certificates =
                    CertificateFactory.getInstance("X.509")
                            .generateCertificates(new ByteArrayInputStream(pem));
            if (certificates.isEmpty() || certificates.size() > 16) {
                throw DeepsetWriteException.failure(
                        "transport", "trust_certificate must contain a bounded X.509 chain");
            }
            KeyStore store = KeyStore.getInstance(KeyStore.getDefaultType());
            store.load(null);
            int index = 0;
            for (Certificate certificate : certificates) {
                store.setCertificateEntry("ca-" + index++, certificate);
            }
            TrustManagerFactory factory =
                    TrustManagerFactory.getInstance(TrustManagerFactory.getDefaultAlgorithm());
            factory.init(store);
            for (TrustManager trust : factory.getTrustManagers()) {
                if (trust instanceof X509TrustManager) {
                    X509TrustManager manager = (X509TrustManager) trust;
                    SSLContext tls = SSLContext.getInstance("TLS");
                    tls.init(null, new TrustManager[] {manager}, null);
                    builder.sslSocketFactory(tls.getSocketFactory(), manager);
                    return;
                }
            }
        } catch (DeepsetWriteException failure) {
            throw failure;
        } catch (IOException | GeneralSecurityException | RuntimeException failure) {
            throw DeepsetWriteException.failure("transport", "could not load trust_certificate");
        }
        throw DeepsetWriteException.failure("transport", "could not establish X.509 trust");
    }
}
