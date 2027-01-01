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
package org.apache.seatunnel.connectors.seatunnel.deputy;

import org.apache.seatunnel.api.configuration.Option;
import org.apache.seatunnel.api.configuration.Options;
import org.apache.seatunnel.api.configuration.util.OptionRule;

import java.util.List;

/**
 * Defines the Deputy tenant, resource selection and bounded read options.
 *
 * <p>The standard masked token key carries the bearer credential.
 */
public final class DeputySourceOptions {
    public static final Option<String> BASE_URL =
            text("base_url", "Deputy HTTPS installation origin.");
    public static final Option<String> TOKEN =
            text("token", "Deputy permanent or OAuth access token.");
    public static final Option<List<String>> RESOURCES =
            Options.key("resources")
                    .listType()
                    .defaultValue(DeputyResource.names())
                    .withDescription("Nonempty ordered list of native Deputy resources.");
    public static final Option<Integer> PAGE_SIZE =
            number("page_size", 500, "Maximum results per Resource API query.");
    public static final Option<Integer> MAX_PAGES =
            number(
                    "max_pages_per_resource",
                    10000,
                    "Maximum query pages per resource, including its terminal request.");
    public static final Option<Integer> MAX_BYTES =
            number("max_response_bytes", 16777216, "Maximum wire and decoded bytes per response.");
    public static final Option<Integer> CONNECT_TIMEOUT =
            number("connect_timeout_ms", 10000, "TCP connection timeout.");
    public static final Option<Integer> REQUEST_TIMEOUT =
            number("request_timeout_ms", 30000, "Deadline for one request attempt.");
    public static final Option<Integer> OPERATION_TIMEOUT =
            number("operation_timeout_ms", 120000, "Deadline for one read including retries.");
    public static final Option<Integer> RETRIES =
            number("max_retries", 3, "Additional attempts for retryable reads.");
    public static final Option<Integer> RETRY_DELAY =
            number("max_retry_delay_ms", 60000, "Maximum accepted retry delay.");
    public static final Option<String> TRUST =
            text(
                    "tls_trust_certificate",
                    "Optional source-local PEM or base64 DER X.509 trust anchor.");

    private DeputySourceOptions() {}

    static OptionRule rule() {
        return OptionRule.builder()
                .required(BASE_URL, TOKEN)
                .optional(
                        RESOURCES,
                        PAGE_SIZE,
                        MAX_PAGES,
                        MAX_BYTES,
                        CONNECT_TIMEOUT,
                        REQUEST_TIMEOUT,
                        OPERATION_TIMEOUT,
                        RETRIES,
                        RETRY_DELAY,
                        TRUST)
                .build();
    }

    private static Option<String> text(String key, String description) {
        return Options.key(key).stringType().noDefaultValue().withDescription(description);
    }

    private static Option<Integer> number(String key, int defaultValue, String description) {
        return Options.key(key).intType().defaultValue(defaultValue).withDescription(description);
    }
}
