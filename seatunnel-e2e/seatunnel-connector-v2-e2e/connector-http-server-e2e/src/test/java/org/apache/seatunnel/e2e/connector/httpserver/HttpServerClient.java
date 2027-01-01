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

package org.apache.seatunnel.e2e.connector.httpserver;

import javax.net.ssl.SSLContext;
import javax.net.ssl.TrustManagerFactory;

import java.io.BufferedReader;
import java.io.ByteArrayInputStream;
import java.io.IOException;
import java.io.InputStream;
import java.io.InputStreamReader;
import java.net.InetSocketAddress;
import java.net.Socket;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpRequest.BodyPublisher;
import java.net.http.HttpRequest.BodyPublishers;
import java.net.http.HttpResponse;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.security.KeyStore;
import java.security.cert.CertificateFactory;
import java.time.Duration;
import java.util.Base64;

/**
 * Sends real HTTP requests from inside the isolated Zeta worker network.
 *
 * <p>This client uses the JDK HTTP client and raw sockets independently of production defaults.
 */
public final class HttpServerClient {
    private HttpServerClient() {}

    /**
     * Reports a bounded request result, or zero when the transport closes without a status.
     *
     * <p>Raw mode can hold an incomplete upload while the test drives a job savepoint or cancel.
     */
    public static void main(String[] args) throws Exception {
        try {
            if ("raw".equals(args[0])) {
                raw(
                        Integer.parseInt(args[1]),
                        Base64.getDecoder().decode(args[2]),
                        args[3],
                        args[4]);
            } else {
                request(args);
            }
        } catch (IOException ignored) {
            System.out.println("0|-|-|-|-|-");
        }
    }

    private static void request(String[] args) throws Exception {
        HttpClient.Builder client =
                HttpClient.newBuilder()
                        .version(HttpClient.Version.HTTP_1_1)
                        .connectTimeout(Duration.ofMillis(1300));
        if (!args[1].equals("-")) {
            client.sslContext(trust(Path.of(args[1])));
        }
        byte[] bytes = Base64.getDecoder().decode(args[5]);
        BodyPublisher body =
                "true".equals(args[10])
                        ? BodyPublishers.ofInputStream(() -> new ByteArrayInputStream(bytes))
                        : BodyPublishers.ofByteArray(bytes);
        HttpRequest.Builder message =
                HttpRequest.newBuilder(URI.create(args[2]))
                        .timeout(Duration.ofSeconds(50))
                        .method(args[3], body)
                        .expectContinue("true".equals(args[11]));
        set(message, "X-Request-Id", args[4]);
        set(message, "Authorization", args[6]);
        set(message, "Content-Type", args[7]);
        set(message, "Content-Encoding", args[8]);
        set(message, "Cookie", args[9]);
        HttpResponse<Void> response =
                client.build().send(message.build(), HttpResponse.BodyHandlers.discarding());
        System.out.println(
                response.statusCode()
                        + "|"
                        + replyHeader(response, "X-Request-Id")
                        + "|"
                        + replyHeader(response, "X-SeaTunnel-Ack")
                        + "|"
                        + replyHeader(response, "Retry-After")
                        + "|"
                        + replyHeader(response, "Allow")
                        + "|"
                        + replyHeader(response, "WWW-Authenticate"));
    }

    private static void set(HttpRequest.Builder request, String header, String value) {
        if (!value.equals("-")) {
            request.header(header, value);
        }
    }

    private static String replyHeader(HttpResponse<?> response, String name) {
        return response.headers().firstValue(name).orElse("-");
    }

    private static void raw(int port, byte[] bytes, String marker, String release)
            throws IOException {
        try (Socket socket = new Socket()) {
            socket.connect(new InetSocketAddress("127.0.0.1", port), 1500);
            socket.setSoTimeout(30000);
            socket.getOutputStream().write(bytes);
            socket.getOutputStream().flush();
            if (!marker.equals("-")) {
                Files.writeString(Path.of(marker), "started");
            }
            if (!release.equals("-")) {
                awaitRelease(Path.of(release));
            }
            BufferedReader input =
                    new BufferedReader(
                            new InputStreamReader(
                                    socket.getInputStream(), StandardCharsets.US_ASCII));
            String status = input.readLine();
            System.out.println(
                    status == null ? "0|-|-|-|-|-" : status.split(" ", 3)[1] + "|-|-|-|-|-");
        }
    }

    private static void awaitRelease(Path marker) {
        long limit = System.nanoTime() + Duration.ofSeconds(10).toNanos();
        while (!Files.exists(marker) && System.nanoTime() - limit < 0) {
            try {
                Thread.sleep(20L);
            } catch (InterruptedException interrupted) {
                Thread.currentThread().interrupt();
                return;
            }
        }
    }

    private static SSLContext trust(Path path) throws Exception {
        KeyStore store = KeyStore.getInstance(KeyStore.getDefaultType());
        store.load(null, null);
        try (InputStream input = Files.newInputStream(path)) {
            store.setCertificateEntry(
                    "http-source",
                    CertificateFactory.getInstance("X.509").generateCertificate(input));
        }
        TrustManagerFactory managers =
                TrustManagerFactory.getInstance(TrustManagerFactory.getDefaultAlgorithm());
        managers.init(store);
        SSLContext tls = SSLContext.getInstance("TLS");
        tls.init(null, managers.getTrustManagers(), null);
        return tls;
    }
}
