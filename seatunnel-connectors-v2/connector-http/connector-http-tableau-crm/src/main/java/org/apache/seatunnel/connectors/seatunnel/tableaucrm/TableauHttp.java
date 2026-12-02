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

package org.apache.seatunnel.connectors.seatunnel.tableaucrm;

import org.apache.seatunnel.shade.com.fasterxml.jackson.core.JsonFactory;
import org.apache.seatunnel.shade.com.fasterxml.jackson.core.JsonParser;
import org.apache.seatunnel.shade.com.fasterxml.jackson.core.StreamReadConstraints;
import org.apache.seatunnel.shade.com.fasterxml.jackson.databind.DeserializationFeature;
import org.apache.seatunnel.shade.com.fasterxml.jackson.databind.JsonNode;
import org.apache.seatunnel.shade.com.fasterxml.jackson.databind.ObjectMapper;
import org.apache.seatunnel.shade.com.fasterxml.jackson.databind.node.ObjectNode;

import org.apache.seatunnel.connectors.seatunnel.tableaucrm.TableauConfig.Auth;

import okhttp3.Call;
import okhttp3.ConnectionPool;
import okhttp3.FormBody;
import okhttp3.HttpUrl;
import okhttp3.MediaType;
import okhttp3.OkHttpClient;
import okhttp3.Request;
import okhttp3.RequestBody;
import okhttp3.Response;
import okhttp3.ResponseBody;

import javax.net.ssl.SSLContext;
import javax.net.ssl.SSLException;
import javax.net.ssl.TrustManager;
import javax.net.ssl.TrustManagerFactory;
import javax.net.ssl.X509TrustManager;

import java.io.ByteArrayInputStream;
import java.io.IOException;
import java.io.InputStream;
import java.net.Proxy;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.security.GeneralSecurityException;
import java.security.KeyFactory;
import java.security.KeyStore;
import java.security.PrivateKey;
import java.security.Signature;
import java.security.cert.Certificate;
import java.security.cert.CertificateFactory;
import java.security.interfaces.RSAPrivateKey;
import java.security.spec.PKCS8EncodedKeySpec;
import java.time.Instant;
import java.time.ZonedDateTime;
import java.time.format.DateTimeFormatter;
import java.util.Base64;
import java.util.Collection;
import java.util.List;
import java.util.concurrent.TimeUnit;
import java.util.function.IntPredicate;

/**
 * Service-local authentication and bounded HTTPS for native CRM Analytics operations.
 *
 * <p>Mutation requests get one attempt. Read retries honor the server's minimum delay within the
 * calling stage deadline. Neither path logs response content or credentials.
 */
final class TableauHttp implements AutoCloseable {
    private static final int READ_LIMIT = 2 * 1024 * 1024;
    private static final int MAX_PEM_BYTES = 65536;
    private static final MediaType JSON_TYPE = MediaType.get("application/json; charset=utf-8");
    private static final ObjectMapper JSON =
            new ObjectMapper(
                            JsonFactory.builder()
                                    .streamReadConstraints(
                                            StreamReadConstraints.builder()
                                                    .maxNestingDepth(64)
                                                    .maxNumberLength(256)
                                                    .build())
                                    .build())
                    .enable(JsonParser.Feature.STRICT_DUPLICATE_DETECTION)
                    .enable(DeserializationFeature.FAIL_ON_TRAILING_TOKENS);
    private static final Base64.Encoder JWT_B64 = Base64.getUrlEncoder().withoutPadding();

    private final TableauConfig options;
    private final HttpUrl instance;
    private final HttpUrl login;
    private final OkHttpClient client;
    private final PrivateKey signingKey;
    // Protected independently of the job's mutable upload state, so cancel can abort I/O.
    private Call activeCall;
    private boolean closed;
    private String accessToken;
    private long renewAt;

    TableauHttp(TableauConfig options) throws IOException {
        this.options = options;
        this.instance = HttpUrl.get(options.instance);
        this.login = HttpUrl.get(options.login);
        this.signingKey = options.auth == Auth.JWT_BEARER ? key(options.keyFile) : null;
        OkHttpClient.Builder builder =
                new OkHttpClient.Builder()
                        .proxy(Proxy.NO_PROXY)
                        .followRedirects(false)
                        .followSslRedirects(false)
                        .retryOnConnectionFailure(false)
                        .connectionPool(new ConnectionPool(1, 20L, TimeUnit.SECONDS))
                        .callTimeout(options.requestTimeout, TimeUnit.MILLISECONDS)
                        .connectTimeout(options.requestTimeout, TimeUnit.MILLISECONDS)
                        .readTimeout(options.requestTimeout, TimeUnit.MILLISECONDS)
                        .addNetworkInterceptor(
                                chain -> {
                                    Response response = chain.proceed(chain.request());
                                    String retry = response.header("Retry-After");
                                    // OkHttp can follow up a 503/zero even when connection retries
                                    // are disabled.
                                    if (response.code() == 503
                                            && retry != null
                                            && retry.matches("0+")) {
                                        List<String> timing = response.headers("Retry-After");
                                        Response.Builder clean =
                                                response.newBuilder().removeHeader("Retry-After");
                                        if (timing.size() > 1) {
                                            clean.header("Retry-After", String.join(", ", timing));
                                        }
                                        return clean.build();
                                    }
                                    return response;
                                });
        if (options.trustCertificate != null) {
            trust(builder, options.trustCertificate);
        }
        this.client = builder.build();
    }

    static ObjectNode object() {
        return JSON.createObjectNode();
    }

    static JsonNode decode(byte[] bytes, String step) throws IOException {
        try {
            String text =
                    StandardCharsets.UTF_8.newDecoder().decode(ByteBuffer.wrap(bytes)).toString();
            JsonNode value = JSON.readTree(text);
            if (value != null && !value.isMissingNode()) {
                return value;
            }
        } catch (IOException | RuntimeException invalid) {
            throw failure(step, "invalid UTF-8 JSON response");
        }
        throw failure(step, "expected a JSON body");
    }

    static String serialize(JsonNode value, String step) throws IOException {
        try {
            return JSON.writeValueAsString(value);
        } catch (IOException | RuntimeException invalid) {
            throw failure(step, "invalid JSON body");
        }
    }

    HttpUrl.Builder path(String resource) {
        return instance.newBuilder()
                .addPathSegment("services")
                .addPathSegment("data")
                .addPathSegment("v" + options.version)
                .addPathSegments(resource);
    }

    /**
     * Obtains checked metadata or status from the explicitly configured Salesforce tenant.
     *
     * <p>Retry uses the same request parameters and stays within the operation's deadline.
     */
    JsonNode get(String step, HttpUrl url, long deadline) throws IOException {
        Request request = request(url, deadline).get().build();
        return decode(exchange(request, step, code -> code == 200, true, true, deadline), step);
    }

    /**
     * Dispatches an object creation or update once and checks its exact acknowledgement.
     *
     * <p>A lost acknowledgement is reported as uncertain without an automatic mutation replay.
     */
    JsonNode mutate(
            String step, String method, HttpUrl url, ObjectNode body, int expected, long deadline)
            throws IOException {
        Request request =
                request(url, deadline)
                        .method(method, RequestBody.create(serialize(body, step), JSON_TYPE))
                        .build();
        byte[] received =
                exchange(request, step, code -> code == expected, false, expected != 204, deadline);
        return expected == 204 ? null : mutationResult(received, step);
    }

    /**
     * Starts the explicitly configured dataflow and requires its JSON job receipt.
     *
     * <p>The start request is dispatched once after the dataset reaches Completed.
     */
    JsonNode startDataflow(ObjectNode body, long deadline) throws IOException {
        String step = "start configured dataflow";
        Request request =
                request(path("wave/dataflowjobs").build(), deadline)
                        .post(RequestBody.create(serialize(body, step), JSON_TYPE))
                        .build();
        return mutationResult(
                exchange(request, step, code -> code == 200 || code == 201, false, true, deadline),
                step);
    }

    private static JsonNode mutationResult(byte[] received, String step) throws IOException {
        try {
            return decode(received, step);
        } catch (IOException invalid) {
            throw unknown(
                    step, "invalid mutation acknowledgement; provider outcome may be unknown");
        }
    }

    private Request.Builder request(HttpUrl url, long deadline) throws IOException {
        if (!url.scheme().equals(instance.scheme())
                || !url.host().equals(instance.host())
                || url.port() != instance.port()) {
            throw failure("request", "unexpected Salesforce origin");
        }
        return requestHeaders(url).header("Authorization", "Bearer " + token(deadline));
    }

    private static Request.Builder requestHeaders(HttpUrl url) {
        return new Request.Builder()
                .url(url)
                .header("Accept", "application/json")
                .header("User-Agent", "Apache-SeaTunnel-TableauCRM/1.0");
    }

    private String token(long deadline) throws IOException {
        if (options.auth == Auth.ACCESS_TOKEN) {
            return options.token;
        }
        if (accessToken != null && System.nanoTime() - renewAt < 0L) {
            return accessToken;
        }
        String step = "JWT exchange";
        Request request =
                requestHeaders(login.newBuilder().addPathSegments("services/oauth2/token").build())
                        .post(
                                new FormBody.Builder()
                                        .add(
                                                "grant_type",
                                                "urn:ietf:params:oauth:grant-type:jwt-bearer")
                                        .add("assertion", assertion())
                                        .build())
                        .build();
        JsonNode response =
                decode(exchange(request, step, code -> code == 200, true, true, deadline), step);
        String token = response.path("access_token").textValue();
        if (!TableauConfig.headerValue(token)
                || !"Bearer".equalsIgnoreCase(response.path("token_type").textValue())) {
            throw failure(step, "OAuth access token response was invalid");
        }
        String returned;
        try {
            returned =
                    TableauConfig.origin(
                            response.path("instance_url").textValue(), TableauSinkOptions.INSTANCE);
        } catch (IllegalArgumentException invalid) {
            throw failure(step, "OAuth response did not name the configured tenant");
        }
        if (!options.instance.equals(returned)) {
            throw failure(step, "OAuth response did not name the configured tenant");
        }
        accessToken = token;
        renewAt = System.nanoTime() + TimeUnit.MINUTES.toNanos(5);
        return token;
    }

    private String assertion() throws IOException {
        String step = "JWT signing";
        ObjectNode claims =
                object().put("iss", options.client)
                        .put("sub", options.user)
                        .put("aud", options.login.substring(0, options.login.length() - 1))
                        .put("exp", Instant.now().plusSeconds(120).getEpochSecond());
        String input =
                "eyJhbGciOiJSUzI1NiJ9."
                        + JWT_B64.encodeToString(
                                serialize(claims, step).getBytes(StandardCharsets.UTF_8));
        try {
            Signature signer = Signature.getInstance("SHA256withRSA");
            signer.initSign(signingKey);
            signer.update(input.getBytes(StandardCharsets.US_ASCII));
            return input + "." + JWT_B64.encodeToString(signer.sign());
        } catch (GeneralSecurityException failure) {
            throw failure(step, "could not sign the Salesforce assertion");
        }
    }

    private byte[] exchange(
            Request request,
            String step,
            IntPredicate accepted,
            boolean reading,
            boolean bodyExpected,
            long deadline)
            throws IOException {
        long expires = Math.min(deadline, after(options.requestTimeout));
        int attempts = reading ? options.attempts : 1;
        String reason = "read retry budget exhausted";
        for (int attempt = 0; attempt < attempts; attempt++) {
            Call call = begin(request, step, expires);
            long wait = 200L << attempt;
            try (Response response = call.execute()) {
                int code = response.code();
                if (accepted.test(code)) {
                    try {
                        return response(response, step, bodyExpected);
                    } catch (TableauFailure invalid) {
                        if (!reading) {
                            throw unknown(
                                    step,
                                    "invalid mutation acknowledgement; provider outcome may be unknown");
                        }
                        throw invalid;
                    }
                }
                if (code == 401 || code == 403) {
                    accessToken = null;
                    throw failure(step, "Salesforce denied the request (HTTP " + code + ")");
                }
                if (!reading) {
                    throw unknown(
                            step,
                            "mutation was not acknowledged (HTTP "
                                    + code
                                    + "); provider outcome may be unknown");
                }
                if (code != 408
                        && code != 429
                        && code != 500
                        && code != 502
                        && code != 503
                        && code != 504) {
                    throw failure(step, "Salesforce rejected the request (HTTP " + code + ")");
                }
                wait = Math.max(wait, retryAfter(response, step));
                reason = "read retry budget exhausted after HTTP " + code;
            } catch (TableauFailure rejected) {
                throw rejected;
            } catch (SSLException invalid) {
                throw failure(step, "TLS certificate or hostname verification failed");
            } catch (IOException lost) {
                if (!reading) {
                    throw unknown(step, "mutation reply was lost; provider outcome may be unknown");
                }
                verifyOpen(step, expires);
                reason = "read retry budget exhausted";
            } finally {
                release(call);
            }
            if (attempt + 1 < attempts) {
                waitFor(wait, expires, step);
            }
        }
        throw failure(step, reason);
    }

    private static byte[] response(Response response, String step, boolean bodyExpected)
            throws IOException {
        ResponseBody body = response.body();
        if (!bodyExpected) {
            if (body != null && body.byteStream().read() != -1) {
                throw failure(
                        step, "invalid empty acknowledgement; provider outcome may be unknown");
            }
            return new byte[0];
        }
        MediaType type = body == null ? null : body.contentType();
        if (type == null
                || !"application".equals(type.type())
                || !("json".equals(type.subtype()) || type.subtype().endsWith("+json"))) {
            throw failure(step, "unexpected response content type");
        }
        String encoding = response.header("Content-Encoding");
        if (encoding != null && !"identity".equalsIgnoreCase(encoding)) {
            throw failure(step, "unsupported response content encoding");
        }
        try (InputStream input = body.byteStream()) {
            byte[] bytes = input.readNBytes(READ_LIMIT + 1);
            if (bytes.length > READ_LIMIT) {
                throw failure(step, "response exceeds the decoded byte budget");
            }
            return bytes;
        }
    }

    private static long retryAfter(Response response, String step) throws IOException {
        List<String> values = response.headers("Retry-After");
        if (values.isEmpty()) {
            return 0L;
        }
        if (values.size() != 1 || values.get(0).length() > 96) {
            throw failure(step, "invalid Retry-After");
        }
        try {
            String value = values.get(0);
            if (value.matches("[0-9]+")) {
                return Math.multiplyExact(1000L, Long.parseLong(value));
            }
            long date =
                    ZonedDateTime.parse(value, DateTimeFormatter.RFC_1123_DATE_TIME)
                            .toInstant()
                            .toEpochMilli();
            return Math.max(0L, date - Instant.now().toEpochMilli());
        } catch (RuntimeException invalid) {
            throw failure(step, "invalid Retry-After");
        }
    }

    /**
     * Waits within the deadline and wakes when the owner closes this transport.
     *
     * <p>Closing a writer can therefore interrupt either a live call or a pending retry delay.
     */
    synchronized void waitFor(long millis, long deadline, String step) throws IOException {
        long nanos = TimeUnit.MILLISECONDS.toNanos(millis);
        if (nanos >= deadline - System.nanoTime()) {
            throw failure(step, "request or processing deadline exceeded");
        }
        long wake = System.nanoTime() + nanos;
        for (long remaining = wake - System.nanoTime();
                remaining > 0;
                remaining = wake - System.nanoTime()) {
            verifyOpen(step, deadline);
            try {
                TimeUnit.NANOSECONDS.timedWait(this, remaining);
            } catch (InterruptedException interrupted) {
                Thread.currentThread().interrupt();
                throw failure(step, "request was cancelled");
            }
        }
        verifyOpen(step, deadline);
    }

    static long after(int millis) {
        return System.nanoTime() + TimeUnit.MILLISECONDS.toNanos(millis);
    }

    private synchronized Call begin(Request request, String step, long deadline)
            throws IOException {
        verifyOpen(step, deadline);
        Call call = client.newCall(request);
        call.timeout().timeout(Math.max(1L, deadline - System.nanoTime()), TimeUnit.NANOSECONDS);
        activeCall = call;
        return call;
    }

    private synchronized void verifyOpen(String step, long deadline) throws IOException {
        if (closed || Thread.currentThread().isInterrupted()) {
            throw failure(step, "request was cancelled");
        }
        if (System.nanoTime() - deadline >= 0L) {
            throw failure(step, "request or processing deadline exceeded");
        }
    }

    private synchronized void release(Call call) {
        if (activeCall == call) {
            activeCall = null;
        }
    }

    /**
     * Cancels the active exchange before evicting this worker's connection pool.
     *
     * <p>It is safe to race teardown with an in-flight request.
     */
    @Override
    public synchronized void close() {
        closed = true;
        notifyAll();
        if (activeCall != null) {
            activeCall.cancel();
        }
        client.connectionPool().evictAll();
        client.dispatcher().executorService().shutdownNow();
    }

    private static PrivateKey key(String file) throws IOException {
        try {
            String text = new String(pem(file), StandardCharsets.US_ASCII).trim();
            String begin = "-----BEGIN PRIVATE KEY-----";
            String end = "-----END PRIVATE KEY-----";
            if (!text.startsWith(begin) || !text.endsWith(end)) {
                throw failure("JWT key", "expected one unencrypted PKCS#8 RSA private key");
            }
            byte[] der =
                    Base64.getDecoder()
                            .decode(
                                    text.substring(begin.length(), text.length() - end.length())
                                            .replaceAll("\\s", ""));
            PrivateKey key =
                    KeyFactory.getInstance("RSA").generatePrivate(new PKCS8EncodedKeySpec(der));
            if (!(key instanceof RSAPrivateKey)
                    || ((RSAPrivateKey) key).getModulus().bitLength() < 2048) {
                throw failure("JWT key", "requires an RSA key of at least 2048 bits");
            }
            return key;
        } catch (IOException | GeneralSecurityException | RuntimeException invalid) {
            throw failure("JWT key", "could not load the configured PKCS#8 RSA key");
        }
    }

    private static void trust(OkHttpClient.Builder client, String file) throws IOException {
        try {
            Collection<? extends Certificate> certificates =
                    CertificateFactory.getInstance("X.509")
                            .generateCertificates(new ByteArrayInputStream(pem(file)));
            if (certificates.isEmpty() || certificates.size() > 32) {
                throw failure("TLS trust", "invalid CA bundle");
            }
            KeyStore store = KeyStore.getInstance(KeyStore.getDefaultType());
            store.load(null, null);
            int index = 0;
            for (Certificate certificate : certificates) {
                store.setCertificateEntry("salesforce-" + index++, certificate);
            }
            TrustManagerFactory factory =
                    TrustManagerFactory.getInstance(TrustManagerFactory.getDefaultAlgorithm());
            factory.init(store);
            TrustManager[] managers = factory.getTrustManagers();
            if (managers.length != 1 || !(managers[0] instanceof X509TrustManager)) {
                throw failure("TLS trust", "invalid CA trust manager");
            }
            SSLContext tls = SSLContext.getInstance("TLS");
            tls.init(null, managers, null);
            client.sslSocketFactory(tls.getSocketFactory(), (X509TrustManager) managers[0]);
        } catch (IOException | GeneralSecurityException | RuntimeException invalid) {
            throw failure("TLS trust", "could not load the configured CA bundle");
        }
    }

    private static byte[] pem(String file) throws IOException {
        try (InputStream input = Files.newInputStream(Path.of(file))) {
            byte[] data = input.readNBytes(MAX_PEM_BYTES + 1);
            if (data.length > MAX_PEM_BYTES) {
                throw failure("PEM", "file exceeds 64 KiB");
            }
            return data;
        }
    }

    static TableauFailure failure(String step, String reason) {
        return new TableauFailure(step, reason, false);
    }

    private static TableauFailure unknown(String step, String reason) {
        return new TableauFailure(step, reason, true);
    }

    /**
     * Sanitized native connector error.
     *
     * <p>Safe context is limited to the step and a fixed diagnostic string.
     */
    static final class TableauFailure extends IOException {
        private static final long serialVersionUID = 1L;

        final boolean outcomeUnknown;

        private TableauFailure(String step, String reason, boolean outcomeUnknown) {
            super("TableauCRM " + step + ": " + reason);
            this.outcomeUnknown = outcomeUnknown;
        }
    }
}
