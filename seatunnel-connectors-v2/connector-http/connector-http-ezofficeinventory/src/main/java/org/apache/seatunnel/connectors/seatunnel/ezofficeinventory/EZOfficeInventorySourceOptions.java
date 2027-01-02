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
package org.apache.seatunnel.connectors.seatunnel.ezofficeinventory;

import org.apache.seatunnel.api.configuration.Option;
import org.apache.seatunnel.api.configuration.Options;
import org.apache.seatunnel.api.configuration.util.OptionRule;

import java.util.List;

/**
 * Defines legacy token/tenant selection and bounded history traversal without arbitrary origins.
 *
 * <p>History timestamps use an explicitly documented timezone while UTC bounds remain frozen.
 */
final class EZOfficeInventorySourceOptions {
    static final Option<String> API_KEY =
            Options.key("api_key")
                    .stringType()
                    .noDefaultValue()
                    .withDescription("Company access token sent only in the native token header.");
    static final Option<String> SUBDOMAIN =
            Options.key("subdomain")
                    .stringType()
                    .noDefaultValue()
                    .withDescription(
                            "Single lowercase tenant DNS label under ezofficeinventory.com, without scheme/path.");
    static final Option<String> START_DATE =
            Options.key("start_date")
                    .stringType()
                    .noDefaultValue()
                    .withDescription(
                            "Inclusive history lower bound in exact UTC YYYY-MM-DDTHH:mm:ssZ format.");
    static final Option<String> END_DATE =
            Options.key("end_date")
                    .stringType()
                    .noDefaultValue()
                    .withDescription(
                            "Optional exclusive UTC history upper bound; omitted values freeze at enumeration time.");
    static final Option<String> HISTORY_TIMEZONE =
            Options.key("history_timezone")
                    .stringType()
                    .defaultValue("UTC")
                    .withDescription(
                            "ZoneId used to interpret timezone-less native history updated_at; ambiguous/gap local times fail.");
    static final Option<List<String>> RESOURCES =
            Options.key("resources")
                    .listType()
                    .defaultValue(
                            java.util.Arrays.stream(EZOfficeInventoryResource.values())
                                    .map(v -> v.key)
                                    .collect(java.util.stream.Collectors.toList()))
                    .withDescription(
                            "Nonempty distinct native resource families; defaults to all seventeen, with automatic history-parent discovery.");
    static final Option<Integer> MAX_PAGES =
            Options.key("max_pages_per_resource")
                    .intType()
                    .defaultValue(10000)
                    .withDescription(
                            "Maximum pages per native resource and parent, from 1 to 100000.");
    static final Option<Integer> MAX_PARENTS =
            Options.key("max_parents")
                    .intType()
                    .defaultValue(10000)
                    .withDescription(
                            "Maximum total distinct discovered sequence numbers across three parent families, from 1 to 100000.");
    static final Option<Integer> MAX_ROWS =
            Options.key("max_rows_per_response")
                    .intType()
                    .defaultValue(20000)
                    .withDescription(
                            "Additional raw response record cap, from 1 to 100000; native page sizes remain 25 or 5.");
    static final Option<Integer> MAX_BYTES =
            Options.key("max_response_bytes")
                    .intType()
                    .defaultValue(16777216)
                    .withDescription(
                            "Independent wire and decoded response byte caps, from 1024 to 67108864.");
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
                            "Whole-page read/retry/validation deadline, up to 600000 milliseconds.");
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
                            "Optional source-local single inline PEM or Base64 DER X.509 certificate.");

    static OptionRule rule() {
        return OptionRule.builder()
                .required(API_KEY, SUBDOMAIN, START_DATE)
                .optional(
                        END_DATE,
                        HISTORY_TIMEZONE,
                        RESOURCES,
                        MAX_PAGES,
                        MAX_PARENTS,
                        MAX_ROWS,
                        MAX_BYTES,
                        CONNECT_TIMEOUT,
                        REQUEST_TIMEOUT,
                        OPERATION_TIMEOUT,
                        RETRIES,
                        RETRY_DELAY,
                        TRUST)
                .build();
    }

    private EZOfficeInventorySourceOptions() {}
}
