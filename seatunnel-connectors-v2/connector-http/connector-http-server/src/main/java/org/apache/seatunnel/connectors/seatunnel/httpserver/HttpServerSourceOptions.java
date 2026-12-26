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
import org.apache.seatunnel.api.configuration.Options;

/**
 * Defines worker-local receiver, authentication, acknowledgement and ingress bounds.
 *
 * <p>The token and certificate password use existing engine secret option names.
 */
final class HttpServerSourceOptions {
    static final Option<String> BIND_ADDRESS =
            Options.key("bind_address")
                    .stringType()
                    .defaultValue("127.0.0.1")
                    .withDescription("Worker IP address that owns the listening port.");

    static final Option<Integer> PORT =
            Options.key("port")
                    .intType()
                    .noDefaultValue()
                    .withDescription("HTTP or HTTPS listening port on one worker.");

    static final Option<String> PATH =
            Options.key("path")
                    .stringType()
                    .defaultValue("/")
                    .withDescription("Exact request path. Query parameters are rejected.");

    static final Option<String> FORMAT =
            Options.key("format")
                    .stringType()
                    .defaultValue("json")
                    .withDescription("Decode each request as json, ndjson, text, or binary.");

    static final Option<String> ACK_MODE =
            Options.key("ack_mode")
                    .stringType()
                    .defaultValue("checkpoint")
                    .withDescription(
                            "Wait for a covering source checkpoint or explicitly acknowledge volatile admission.");

    static final Option<String> TOKEN =
            Options.key("token")
                    .stringType()
                    .noDefaultValue()
                    .withDescription(
                            "Optional Authorization Bearer token. Required when binding outside loopback.");

    static final Option<String> TLS_KEYSTORE_PATH =
            Options.key("tls_keystore_path")
                    .stringType()
                    .noDefaultValue()
                    .withDescription(
                            "Absolute path to a worker-local PKCS12 certificate and private key.");

    static final Option<String> PASSWORD =
            Options.key("password")
                    .stringType()
                    .noDefaultValue()
                    .withDescription("PKCS12 keystore and private key password.");

    static final Option<Integer> MAX_REQUEST_BYTES =
            Options.key("max_request_bytes")
                    .intType()
                    .defaultValue(1048576)
                    .withDescription("Independent wire and decoded request limits in bytes.");

    static final Option<Integer> MAX_PENDING_REQUESTS =
            Options.key("max_pending_requests")
                    .intType()
                    .defaultValue(64)
                    .withDescription(
                            "Maximum accepted requests awaiting emission or a covering checkpoint.");

    static final Option<Integer> MAX_BUFFER_BYTES =
            Options.key("max_buffer_bytes")
                    .intType()
                    .defaultValue(16777216)
                    .withDescription(
                            "Maximum total queued and emitting record payload weight in bytes.");

    static final Option<Integer> MAX_CONCURRENT_REQUESTS =
            Options.key("max_concurrent_requests")
                    .intType()
                    .defaultValue(8)
                    .withDescription(
                            "Maximum in-flight connections handled by the scoped listener.");

    static final Option<Integer> READ_TIMEOUT_MS =
            Options.key("read_timeout_ms")
                    .intType()
                    .defaultValue(10000)
                    .withDescription(
                            "Maximum time to receive one complete request, including TLS handshake.");

    static final Option<Integer> ACK_TIMEOUT_MS =
            Options.key("ack_timeout_ms")
                    .intType()
                    .defaultValue(60000)
                    .withDescription(
                            "Maximum time a network handler waits for checkpoint acknowledgement.");

    static final Option<Integer> MAX_RECENT_RECEIPTS =
            Options.key("max_recent_receipts")
                    .intType()
                    .defaultValue(1024)
                    .withDescription(
                            "Number of recent fully emitted request identities retained for duplicate detection.");

    private HttpServerSourceOptions() {}
}
