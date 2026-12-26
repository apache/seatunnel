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
package org.apache.seatunnel.connectors.seatunnel.emailoctopus;

import org.apache.seatunnel.api.configuration.Option;
import org.apache.seatunnel.api.configuration.Options;
import org.apache.seatunnel.api.configuration.util.OptionRule;

import java.util.List;

/**
 * Defines native collection selection and finite HTTPS resource budgets.
 *
 * <p>The fixed API version is v1.6; this source does not claim the newer v2 protocol.
 */
final class EmailOctopusSourceOptions {
    static final Option<String> API_KEY =
            Options.key("api_key")
                    .stringType()
                    .noDefaultValue()
                    .withDescription(
                            "Native API key sent only as the required HTTPS api_key query parameter.");
    static final Option<List<String>> RESOURCES =
            Options.key("resources")
                    .listType()
                    .defaultValue(EmailOctopusResource.names())
                    .withDescription("Ordered nonempty distinct campaigns and lists collections.");
    static final Option<Integer> PAGE_SIZE =
            Options.key("page_size")
                    .intType()
                    .defaultValue(50)
                    .withDescription("Native limit from 1 to 100 records.");
    static final Option<Integer> MAX_PAGES =
            Options.key("max_pages_per_resource")
                    .intType()
                    .defaultValue(10000)
                    .withDescription(
                            "Maximum logical pages per selected resource, from 1 to 100000.");
    static final Option<Integer> MAX_BYTES =
            Options.key("max_response_bytes")
                    .intType()
                    .defaultValue(16777216)
                    .withDescription(
                            "Independent wire and decoded byte caps, from 1024 to 67108864.");
    static final Option<Integer> CONNECT_TIMEOUT =
            Options.key("connect_timeout_ms")
                    .intType()
                    .defaultValue(10000)
                    .withDescription("TCP connect timeout, from 100 to 300000 milliseconds.");
    static final Option<Integer> REQUEST_TIMEOUT =
            Options.key("request_timeout_ms")
                    .intType()
                    .defaultValue(30000)
                    .withDescription(
                            "Per-attempt HTTPS deadline, from 100 to 300000 milliseconds.");
    static final Option<Integer> OPERATION_TIMEOUT =
            Options.key("operation_timeout_ms")
                    .intType()
                    .defaultValue(120000)
                    .withDescription(
                            "Whole-page deadline including retries and parsing, up to 600000 milliseconds.");
    static final Option<Integer> RETRIES =
            Options.key("max_retries")
                    .intType()
                    .defaultValue(3)
                    .withDescription("Additional eligible read attempts, from 0 to 8.");
    static final Option<Integer> RETRY_DELAY =
            Options.key("max_retry_delay_ms")
                    .intType()
                    .defaultValue(60000)
                    .withDescription(
                            "Maximum accepted retry wait, from 250 to 600000 milliseconds.");
    static final Option<String> TRUST =
            Options.key("tls_trust_certificate")
                    .stringType()
                    .noDefaultValue()
                    .withDescription(
                            "Optional single inline PEM or Base64 DER X.509 source-local trust anchor.");

    static OptionRule rule() {
        return OptionRule.builder()
                .required(API_KEY)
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

    private EmailOctopusSourceOptions() {}
}
