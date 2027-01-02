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
package org.apache.seatunnel.connectors.seatunnel.datascope;

import org.apache.seatunnel.api.configuration.Option;
import org.apache.seatunnel.api.configuration.Options;
import org.apache.seatunnel.api.configuration.util.OptionRule;

import java.util.List;

/** Configuration options and validation rule advertised by the DataScopeSource factory. */
final class DataScopeSourceOptions {
    static final String DEFAULT_ORIGIN = "https://www.mydatascope.com";

    static final Option<String> TOKEN =
            Options.key("token")
                    .stringType()
                    .noDefaultValue()
                    .withDescription("DataScope API key; sent as the raw Authorization header.");

    static final Option<List<String>> RESOURCES =
            Options.key("resources")
                    .listType()
                    .defaultValue(List.of("locations", "answers", "lists", "notifications"))
                    .withDescription(
                            "Ordered subset of locations, answers, lists and notifications.");

    static final Option<String> START =
            Options.key("start_date")
                    .stringType()
                    .noDefaultValue()
                    .withDescription(
                            "Inclusive account date, ISO offset timestamp, or legacy dd/MM/yyyy HH:mm. Required for answers or notifications.");

    static final Option<String> END =
            Options.key("end_date")
                    .stringType()
                    .noDefaultValue()
                    .withDescription(
                            "Exclusive account date YYYY-MM-DD. Defaults to the initial scan time.");

    static final Option<String> TIMEZONE =
            Options.key("account_timezone")
                    .stringType()
                    .defaultValue("UTC")
                    .withDescription("DataScope account timezone for native date boundaries.");

    static final Option<Integer> WINDOW =
            Options.key("window_days")
                    .intType()
                    .defaultValue(7)
                    .withDescription("Number of account days per answers or notifications window.");

    static final Option<String> METADATA_TYPE =
            Options.key("metadata_type")
                    .stringType()
                    .noDefaultValue()
                    .withDescription("Optional native list code for the lists resource.");

    static final Option<Integer> PAGE_SIZE =
            Options.key("page_size")
                    .intType()
                    .defaultValue(200)
                    .withDescription("Maximum requested records per answers page, from 1 to 200.");

    static final Option<Integer> REQUESTS =
            Options.key("max_requests")
                    .intType()
                    .defaultValue(10000)
                    .withDescription("Maximum logical provider responses in one scan.");

    static final Option<Integer> ATTEMPTS =
            Options.key("max_attempts")
                    .intType()
                    .defaultValue(4)
                    .withDescription("Maximum attempts per read, including the initial request.");

    static final Option<Integer> INTERVAL =
            Options.key("min_request_interval_ms")
                    .intType()
                    .defaultValue(1000)
                    .withDescription("Worker-local minimum spacing after each HTTP attempt.");

    static final Option<Integer> TIMEOUT =
            Options.key("request_timeout_ms")
                    .intType()
                    .defaultValue(30000)
                    .withDescription("Deadline including request pacing, retries and decoding.");

    static final Option<Integer> BYTES =
            Options.key("max_response_bytes")
                    .intType()
                    .defaultValue(8388608)
                    .withDescription("Maximum decoded bytes in one response.");

    static final Option<String> ENDPOINT =
            Options.key("endpoint")
                    .stringType()
                    .defaultValue(DEFAULT_ORIGIN)
                    .withDescription(
                            "HTTPS origin without path. A custom origin requires trust_certificate.");

    static final Option<String> TRUST =
            Options.key("trust_certificate")
                    .stringType()
                    .noDefaultValue()
                    .withDescription(
                            "Worker-local X.509 PEM path required for a custom HTTPS origin.");

    static OptionRule rules() {
        return OptionRule.builder()
                .required(TOKEN)
                .optional(
                        RESOURCES,
                        START,
                        END,
                        TIMEZONE,
                        WINDOW,
                        METADATA_TYPE,
                        PAGE_SIZE,
                        REQUESTS,
                        ATTEMPTS,
                        INTERVAL,
                        TIMEOUT,
                        BYTES,
                        ENDPOINT,
                        TRUST)
                .build();
    }

    private DataScopeSourceOptions() {}
}
