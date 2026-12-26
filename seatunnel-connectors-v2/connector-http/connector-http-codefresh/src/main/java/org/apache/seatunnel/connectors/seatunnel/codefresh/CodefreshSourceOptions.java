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
package org.apache.seatunnel.connectors.seatunnel.codefresh;

import org.apache.seatunnel.api.configuration.Option;
import org.apache.seatunnel.api.configuration.Options;
import org.apache.seatunnel.api.configuration.util.OptionRule;

import java.util.List;

/** Configuration options and validation rule for the Codefresh source. */
final class CodefreshSourceOptions {
    static final Option<String> TOKEN =
            Options.key("token")
                    .stringType()
                    .noDefaultValue()
                    .withDescription("Codefresh API key for the selected read permissions.");
    static final Option<List<String>> RESOURCES =
            Options.key("resources")
                    .listType()
                    .noDefaultValue()
                    .withDescription("Codefresh resources to scan.");
    static final Option<String> ACCOUNT =
            Options.key("account_id")
                    .stringType()
                    .noDefaultValue()
                    .withDescription(
                            "Account ID whose users are selected by the accounts resource.");
    static final Option<String> START =
            Options.key("start_date")
                    .stringType()
                    .noDefaultValue()
                    .withDescription("RFC 3339 lower time bound for builds and audit.");
    static final Option<String> END =
            Options.key("end_date")
                    .stringType()
                    .noDefaultValue()
                    .withDescription(
                            "RFC 3339 upper time bound for builds and audit. Defaults to scan initialization.");
    static final Option<List<String>> REPORT_NAMES =
            Options.key("report_names")
                    .listType()
                    .noDefaultValue()
                    .withDescription(
                            "Optional subset of report names discovered from analytics metadata.");
    static final Option<List<String>> REPORT_DATES =
            Options.key("report_date_range")
                    .listType()
                    .noDefaultValue()
                    .withDescription("Two ordered yyyy-MM-dd values for analytics reports.");
    static final Option<String> REPORT_GRANULARITY =
            Options.key("report_granularity")
                    .stringType()
                    .noDefaultValue()
                    .withDescription("Optional analytics time granularity: day or month.");
    static final Option<String> ENDPOINT =
            Options.key("endpoint")
                    .stringType()
                    .defaultValue("https://g.codefresh.io")
                    .withDescription("Codefresh HTTPS origin, without the /api path.");
    static final Option<String> TRUST_CERTIFICATE =
            Options.key("trust_certificate")
                    .stringType()
                    .noDefaultValue()
                    .withDescription("Optional worker-local X.509 PEM file for this client.");
    static final Option<Integer> PAGE_SIZE =
            Options.key("page_size")
                    .intType()
                    .defaultValue(100)
                    .withDescription(
                            "Requested size for builds, audit, projects, pipelines and step types.");
    static final Option<Integer> MAX_REQUESTS =
            Options.key("max_requests")
                    .intType()
                    .defaultValue(10000)
                    .withDescription("Maximum committed provider responses in the scan.");
    static final Option<Integer> MAX_ATTEMPTS =
            Options.key("max_attempts")
                    .intType()
                    .defaultValue(4)
                    .withDescription("Maximum attempts for reads with stateless pagination.");
    static final Option<Integer> INTERVAL =
            Options.key("min_request_interval_ms")
                    .intType()
                    .defaultValue(100)
                    .withDescription("Worker-local spacing after each HTTP attempt completes.");
    static final Option<Integer> TIMEOUT =
            Options.key("request_timeout_ms")
                    .intType()
                    .defaultValue(30000)
                    .withDescription(
                            "Per-response deadline including spacing, retries and decoding.");
    static final Option<Integer> MAX_BYTES =
            Options.key("max_response_bytes")
                    .intType()
                    .defaultValue(8388608)
                    .withDescription("Maximum decoded JSON response bytes.");

    static OptionRule rules() {
        return OptionRule.builder()
                .required(TOKEN, RESOURCES)
                .optional(
                        ACCOUNT,
                        START,
                        END,
                        REPORT_NAMES,
                        REPORT_DATES,
                        REPORT_GRANULARITY,
                        ENDPOINT,
                        TRUST_CERTIFICATE,
                        PAGE_SIZE,
                        MAX_REQUESTS,
                        MAX_ATTEMPTS,
                        INTERVAL,
                        TIMEOUT,
                        MAX_BYTES)
                .build();
    }

    private CodefreshSourceOptions() {}
}
