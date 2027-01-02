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
package org.apache.seatunnel.connectors.seatunnel.eventbrite;

import org.apache.seatunnel.api.configuration.Option;
import org.apache.seatunnel.api.configuration.Options;
import org.apache.seatunnel.api.configuration.util.OptionRule;

import java.util.List;

/**
 * Defines personal-token reads, bounded output windows and finite discovery/pagination budgets.
 *
 * <p>Time predicates do not suppress the full parent discovery required by selected children.
 */
final class EventbriteSourceOptions {
    static final Option<String> PRIVATE_TOKEN =
            Options.key("private_token")
                    .stringType()
                    .noDefaultValue()
                    .withDescription(
                            "Native personal token sent only in Authorization Bearer at the fixed API host.");
    static final Option<String> START_DATE =
            Options.key("start_date")
                    .stringType()
                    .noDefaultValue()
                    .withDescription(
                            "Inclusive UTC whole-second lower bound for selected dated output resources.");
    static final Option<List<String>> RESOURCES =
            Options.key("resources")
                    .listType()
                    .defaultValue(EventbriteResource.names())
                    .withDescription(
                            "Nonempty distinct selected native read families; dependencies are discovered automatically.");
    static final Option<String> END_DATE =
            Options.key("end_date")
                    .stringType()
                    .noDefaultValue()
                    .withDescription(
                            "Exclusive UTC whole-second output upper bound; omitted values freeze once at enumeration.");
    static final Option<Integer> PAGE_SIZE =
            Options.key("page_size")
                    .intType()
                    .defaultValue(50)
                    .withDescription(
                            "Connector page-size budget 1 to 200, sent only to the documented organization event-list endpoint.");
    static final Option<Integer> MAX_PAGES =
            Options.key("max_pages_per_resource")
                    .intType()
                    .defaultValue(10000)
                    .withDescription(
                            "Maximum logical pages per resource and parent, from 1 to 100000.");
    static final Option<Integer> MAX_ROWS =
            Options.key("max_rows_per_response")
                    .intType()
                    .defaultValue(20000)
                    .withDescription("Maximum raw records in a response, from 1 to 100000.");
    static final Option<Integer> MAX_SUBJECTS =
            Options.key("max_subjects")
                    .intType()
                    .defaultValue(10000)
                    .withDescription(
                            "Maximum combined discovered organization IDs and organization/event pairs, from 1 to 100000.");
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
                .required(PRIVATE_TOKEN, START_DATE)
                .optional(
                        RESOURCES,
                        END_DATE,
                        PAGE_SIZE,
                        MAX_PAGES,
                        MAX_ROWS,
                        MAX_SUBJECTS,
                        MAX_BYTES,
                        CONNECT_TIMEOUT,
                        REQUEST_TIMEOUT,
                        OPERATION_TIMEOUT,
                        RETRIES,
                        RETRY_DELAY,
                        TRUST)
                .build();
    }

    private EventbriteSourceOptions() {}
}
