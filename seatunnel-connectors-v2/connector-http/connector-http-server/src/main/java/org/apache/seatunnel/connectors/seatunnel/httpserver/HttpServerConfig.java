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

package org.apache.seatunnel.connectors.seatunnel.httpserver;

import org.apache.seatunnel.api.configuration.Option;
import org.apache.seatunnel.api.configuration.ReadonlyConfig;

import java.io.Serializable;
import java.net.InetAddress;
import java.net.UnknownHostException;
import java.nio.file.InvalidPathException;
import java.nio.file.Path;
import java.util.List;
import java.util.regex.Pattern;

import static org.apache.seatunnel.connectors.seatunnel.httpserver.HttpServerSourceOptions.ACK_MODE;
import static org.apache.seatunnel.connectors.seatunnel.httpserver.HttpServerSourceOptions.ACK_TIMEOUT_MS;
import static org.apache.seatunnel.connectors.seatunnel.httpserver.HttpServerSourceOptions.BIND_ADDRESS;
import static org.apache.seatunnel.connectors.seatunnel.httpserver.HttpServerSourceOptions.FORMAT;
import static org.apache.seatunnel.connectors.seatunnel.httpserver.HttpServerSourceOptions.MAX_BUFFER_BYTES;
import static org.apache.seatunnel.connectors.seatunnel.httpserver.HttpServerSourceOptions.MAX_CONCURRENT_REQUESTS;
import static org.apache.seatunnel.connectors.seatunnel.httpserver.HttpServerSourceOptions.MAX_PENDING_REQUESTS;
import static org.apache.seatunnel.connectors.seatunnel.httpserver.HttpServerSourceOptions.MAX_RECENT_RECEIPTS;
import static org.apache.seatunnel.connectors.seatunnel.httpserver.HttpServerSourceOptions.MAX_REQUEST_BYTES;
import static org.apache.seatunnel.connectors.seatunnel.httpserver.HttpServerSourceOptions.PASSWORD;
import static org.apache.seatunnel.connectors.seatunnel.httpserver.HttpServerSourceOptions.PATH;
import static org.apache.seatunnel.connectors.seatunnel.httpserver.HttpServerSourceOptions.PORT;
import static org.apache.seatunnel.connectors.seatunnel.httpserver.HttpServerSourceOptions.READ_TIMEOUT_MS;
import static org.apache.seatunnel.connectors.seatunnel.httpserver.HttpServerSourceOptions.TLS_KEYSTORE_PATH;
import static org.apache.seatunnel.connectors.seatunnel.httpserver.HttpServerSourceOptions.TOKEN;

/**
 * Validates one worker-local HTTP server.
 *
 * <p>A non-loopback socket requires TLS and a bearer credential. The checkpoint scope contains
 * digests of read-sensitive settings, without storing their original values in split state.
 */
final class HttpServerConfig implements Serializable {
    private static final long serialVersionUID = 1L;
    private static final Pattern IPV4 = Pattern.compile("[0-9]{1,3}(?:[.][0-9]{1,3}){3}");
    private static final Pattern IPV6 = Pattern.compile("[0-9a-fA-F:.]+");
    private static final Pattern EXACT_PATH =
            Pattern.compile("/(?:[A-Za-z0-9_~-]+(?:[.][A-Za-z0-9_~-]+)*(?:/|$))*");
    private static final int MIB = 1024 * 1024;
    static final int MAX_ROWS = 1024;

    final InetAddress address;
    final int port;
    final String path;
    final Format format;
    final Ack mode;
    final String token;
    final String keyStorePath;
    final String password;
    final int maxRequestBytes;
    final int maxPending;
    final int maxBufferBytes;
    final int maxClients;
    final int readTimeoutMs;
    final int ackTimeoutMs;
    final int maxRecent;
    final String scope;

    HttpServerConfig(ReadonlyConfig config) {
        address = address(config.get(BIND_ADDRESS));
        port = number(config, PORT, 1, 65535);
        path = config.get(PATH);
        if (path.length() > 256 || !EXACT_PATH.matcher(path).matches()) {
            throw invalid("path must be one exact absolute request path");
        }
        format = Format.of(config.get(FORMAT));
        mode = Ack.of(config.get(ACK_MODE));
        token = config.getOptional(TOKEN).map(HttpServerConfig::token).orElse(null);
        keyStorePath =
                config.getOptional(TLS_KEYSTORE_PATH).map(HttpServerConfig::file).orElse(null);
        password = config.getOptional(PASSWORD).orElse(null);
        if ((keyStorePath == null) != (password == null)
                || password != null && (password.isEmpty() || password.length() > 1024)) {
            throw invalid("tls_keystore_path and a nonempty password must be configured together");
        }
        if (!address.isLoopbackAddress() && (keyStorePath == null || token == null)) {
            throw invalid("a bind outside loopback requires TLS and token");
        }
        maxRequestBytes = number(config, MAX_REQUEST_BYTES, 1, 8 * MIB);
        maxPending = number(config, MAX_PENDING_REQUESTS, 1, 256);
        maxBufferBytes = number(config, MAX_BUFFER_BYTES, 1024, 64 * MIB);
        maxClients = number(config, MAX_CONCURRENT_REQUESTS, 1, 32);
        readTimeoutMs = number(config, READ_TIMEOUT_MS, 1, 120000);
        ackTimeoutMs = number(config, ACK_TIMEOUT_MS, 1, 300000);
        maxRecent = number(config, MAX_RECENT_RECEIPTS, maxPending, 4096);
        if (4L * maxRequestBytes * maxClients + maxBufferBytes > 256L * MIB) {
            throw invalid("configured request and queue byte budget exceeds 256 MiB");
        }
        scope =
                HttpServerPayload.fingerprint(
                        List.of(
                                address.getHostAddress(),
                                Integer.toString(port),
                                path,
                                format.id,
                                mode.id,
                                token == null ? "" : token,
                                Integer.toString(maxRecent)));
    }

    private static InetAddress address(String raw) {
        if (!IPV4.matcher(raw).matches() && !(raw.contains(":") && IPV6.matcher(raw).matches())) {
            throw invalid("bind_address must be an IP literal");
        }
        try {
            return InetAddress.getByName(raw);
        } catch (UnknownHostException ignored) {
            throw invalid("bind_address must be an IP literal");
        }
    }

    private static String token(String value) {
        if (value.isEmpty()
                || value.length() > 4096
                || !value.chars().allMatch(ch -> ch >= 33 && ch <= 126)) {
            throw invalid("token must be a nonblank visible ASCII credential");
        }
        return value;
    }

    private static String file(String value) {
        try {
            if (Path.of(value).isAbsolute()) {
                return value;
            }
        } catch (InvalidPathException ignored) {
            // Do not expose a worker's filesystem path.
        }
        throw invalid("tls_keystore_path must be an absolute path");
    }

    private static int number(ReadonlyConfig options, Option<Integer> option, int min, int max) {
        Integer value = options.get(option);
        if (value == null || value < min || value > max) {
            throw invalid(option.key() + " is outside the permitted range");
        }
        return value;
    }

    private static IllegalArgumentException invalid(String reason) {
        return new IllegalArgumentException("HttpServer source: " + reason);
    }

    /**
     * Selects the parser for one request body.
     *
     * <p>Limits apply before any row is queued.
     */
    enum Format {
        JSON("json"),
        NDJSON("ndjson"),
        TEXT("text"),
        BINARY("binary");

        final String id;

        Format(String id) {
            this.id = id;
        }

        static Format of(String raw) {
            for (Format format : values()) {
                if (format.id.equals(raw)) {
                    return format;
                }
            }
            throw invalid("format must be json, ndjson, text, or binary");
        }
    }

    /**
     * Controls the point at which an HTTP client receives a positive response.
     *
     * <p>The checkpoint mode waits for an observed source checkpoint rather than a downstream
     * system receipt.
     */
    enum Ack {
        CHECKPOINT("checkpoint"),
        ADMISSION("admission");

        final String id;

        Ack(String id) {
            this.id = id;
        }

        static Ack of(String raw) {
            for (Ack mode : values()) {
                if (mode.id.equals(raw)) {
                    return mode;
                }
            }
            throw invalid("ack_mode must be checkpoint or admission");
        }
    }
}
