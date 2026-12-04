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
package org.apache.seatunnel.connectors.seatunnel.drip;

import org.apache.seatunnel.api.configuration.Option;
import org.apache.seatunnel.api.configuration.Options;
import org.apache.seatunnel.api.configuration.util.OptionRule;

import java.util.List;

/** Configuration options and validation rule for the Drip source. */
final class DripSourceOptions {
    static final String DEFAULT_ENDPOINT = "https://api.getdrip.com";

    static final Option<String> TOKEN =
            Options.key("token")
                    .stringType()
                    .noDefaultValue()
                    .withDescription(
                            "Personal Drip API token, used as the Basic username with an empty password.");
    static final Option<List<String>> RESOURCES =
            Options.key("resources")
                    .listType()
                    .defaultValue(
                            List.of(
                                    "accounts",
                                    "broadcasts",
                                    "campaigns",
                                    "users",
                                    "workflows",
                                    "subscribers",
                                    "custom_fields",
                                    "conversions",
                                    "events",
                                    "tags",
                                    "webhooks"))
                    .withDescription("Ordered nonempty subset of Drip read resources.");
    static final Option<String> ENDPOINT =
            Options.key("endpoint")
                    .stringType()
                    .defaultValue(DEFAULT_ENDPOINT)
                    .withDescription("Drip HTTPS origin without a path.");
    static final Option<String> TRUST =
            Options.key("trust_certificate")
                    .stringType()
                    .noDefaultValue()
                    .withDescription("Inline X.509 PEM chain for a custom HTTPS origin.");
    static final Option<Integer> PAGE_SIZE =
            Options.key("page_size")
                    .intType()
                    .defaultValue(100)
                    .withDescription(
                            "Requested page size where supported. Broadcasts are capped at 100.");
    static final Option<Integer> REQUESTS =
            Options.key("max_requests")
                    .intType()
                    .defaultValue(10000)
                    .withDescription(
                            "Maximum completed logical list requests across discovery and accounts.");
    static final Option<Integer> ATTEMPTS =
            Options.key("max_attempts")
                    .intType()
                    .defaultValue(4)
                    .withDescription("Maximum attempts for one read, including the first.");
    static final Option<Integer> SPACING =
            Options.key("min_request_interval_ms")
                    .intType()
                    .defaultValue(1000)
                    .withDescription("Minimum spacing between worker-local HTTP attempts.");
    static final Option<Integer> TIMEOUT =
            Options.key("request_timeout_ms")
                    .intType()
                    .defaultValue(30000)
                    .withDescription("Request deadline including pacing, retries and decode.");
    static final Option<Integer> BYTES =
            Options.key("max_response_bytes")
                    .intType()
                    .defaultValue(16 * 1024 * 1024)
                    .withDescription("Maximum decoded response size in bytes.");

    static OptionRule rules() {
        return OptionRule.builder()
                .required(TOKEN)
                .optional(
                        RESOURCES, ENDPOINT, TRUST, PAGE_SIZE, REQUESTS, ATTEMPTS, SPACING, TIMEOUT,
                        BYTES)
                .build();
    }

    private DripSourceOptions() {}
}
