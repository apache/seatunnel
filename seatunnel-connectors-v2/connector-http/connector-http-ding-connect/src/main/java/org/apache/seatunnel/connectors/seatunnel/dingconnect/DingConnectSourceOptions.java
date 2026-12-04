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
package org.apache.seatunnel.connectors.seatunnel.dingconnect;

import org.apache.seatunnel.api.configuration.Option;
import org.apache.seatunnel.api.configuration.Options;
import org.apache.seatunnel.api.configuration.util.OptionRule;

import java.util.List;

/** Declares the DingConnect source options used by the factory and configuration parser. */
final class DingConnectSourceOptions {
    static final String PROVIDER = "https://api.dingconnect.com";

    static final Option<String> TOKEN =
            Options.key("token")
                    .stringType()
                    .noDefaultValue()
                    .withDescription("Ding Connect API key sent in the native api_key header.");
    static final Option<String> ENDPOINT =
            Options.key("endpoint")
                    .stringType()
                    .defaultValue(PROVIDER)
                    .withDescription("Ding Connect HTTPS origin without an API path.");
    static final Option<List<String>> RESOURCES =
            Options.key("resources")
                    .listType()
                    .defaultValue(
                            List.of(
                                    "countries",
                                    "currencies",
                                    "regions",
                                    "products",
                                    "providers",
                                    "error_code_descriptions",
                                    "promotions",
                                    "product_descriptions"))
                    .withDescription("Ordered subset of Ding Connect catalog resources.");
    static final Option<String> CORRELATION =
            Options.key("correlation_id")
                    .stringType()
                    .noDefaultValue()
                    .withDescription("Optional X-Correlation-Id header sent without modification.");
    static final Option<String> START =
            Options.key("start_date")
                    .stringType()
                    .noDefaultValue()
                    .withDescription("Inclusive RFC3339 expiration lower bound for promotions.");
    static final Option<String> END =
            Options.key("end_date")
                    .stringType()
                    .noDefaultValue()
                    .withDescription(
                            "Inclusive RFC3339 expiration upper bound for promotions. Defaults to the first split's creation time.");
    static final Option<Integer> ATTEMPTS =
            Options.key("max_attempts")
                    .intType()
                    .defaultValue(4)
                    .withDescription("Maximum HTTP attempts for a resource, including the first.");
    static final Option<Integer> INTERVAL =
            Options.key("min_request_interval_ms")
                    .intType()
                    .defaultValue(100)
                    .withDescription("Worker-local minimum spacing after each HTTP attempt.");
    static final Option<Integer> TIMEOUT =
            Options.key("request_timeout_ms")
                    .intType()
                    .defaultValue(30000)
                    .withDescription(
                            "One resource deadline including pacing, retries and decoding.");
    static final Option<Integer> BYTES =
            Options.key("max_response_bytes")
                    .intType()
                    .defaultValue(16 * 1024 * 1024)
                    .withDescription("Maximum decoded bytes in a catalog result.");
    static final Option<String> TRUST =
            Options.key("trust_certificate")
                    .stringType()
                    .noDefaultValue()
                    .withDescription("Inline X.509 PEM trust material for a custom HTTPS origin.");

    private DingConnectSourceOptions() {}

    static OptionRule rules() {
        return OptionRule.builder()
                .required(TOKEN)
                .optional(
                        ENDPOINT,
                        RESOURCES,
                        CORRELATION,
                        START,
                        END,
                        ATTEMPTS,
                        INTERVAL,
                        TIMEOUT,
                        BYTES,
                        TRUST)
                .build();
    }
}
