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
package org.apache.seatunnel.connectors.seatunnel.curve;

import org.apache.seatunnel.api.configuration.Option;
import org.apache.seatunnel.api.configuration.Options;
import org.apache.seatunnel.api.configuration.util.OptionRule;

/**
 * Defines optional DefiLlama authentication and limits for the Curve aggregate response.
 *
 * <p>The original public endpoint requires no credentials.
 */
public final class CurveSourceOptions {
    public static final Option<String> ACCESS_KEY =
            text("access_key", "Optional DefiLlama Pro API key.");
    public static final Option<String> CERTIFICATE =
            text(
                    "tls_trust_certificate",
                    "Optional source-local PEM or base64 DER X.509 trust anchor.");
    public static final Option<Integer> CONNECT_TIMEOUT =
            number("connect_timeout_ms", 10000, "TCP connection timeout.");
    public static final Option<Integer> REQUEST_TIMEOUT =
            number("request_timeout_ms", 30000, "Deadline for one HTTPS attempt.");
    public static final Option<Integer> OPERATION_TIMEOUT =
            number("operation_timeout_ms", 180000, "Deadline across all attempts and retry waits.");
    public static final Option<Integer> RETRIES =
            number("max_retries", 3, "Maximum additional read attempts.");
    public static final Option<Integer> RETRY_DELAY =
            number(
                    "max_retry_delay_ms",
                    120000,
                    "Maximum allowed server throttle or local backoff.");
    public static final Option<Integer> RESPONSE_BYTES =
            number(
                    "max_response_bytes",
                    67108864,
                    "Total input cap, applied independently to wire and decoded bytes.");
    public static final Option<Integer> RECORD_BYTES =
            number(
                    "max_record_bytes",
                    16777216,
                    "Maximum UTF-8 size of the selected chain record.");

    private CurveSourceOptions() {}

    static OptionRule rule() {
        return OptionRule.builder()
                .optional(
                        ACCESS_KEY,
                        CERTIFICATE,
                        CONNECT_TIMEOUT,
                        REQUEST_TIMEOUT,
                        OPERATION_TIMEOUT,
                        RETRIES,
                        RETRY_DELAY,
                        RESPONSE_BYTES,
                        RECORD_BYTES)
                .build();
    }

    private static Option<String> text(String name, String text) {
        return Options.key(name).stringType().noDefaultValue().withDescription(text);
    }

    private static Option<Integer> number(String name, int value, String text) {
        return Options.key(name).intType().defaultValue(value).withDescription(text);
    }
}
