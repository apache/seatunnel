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
package org.apache.seatunnel.connectors.seatunnel.employmenthero;

import org.apache.seatunnel.api.configuration.Option;
import org.apache.seatunnel.api.configuration.Options;
import org.apache.seatunnel.api.configuration.util.OptionRule;

import java.util.List;

/**
 * Defines native OAuth, selected resources and finite discovery/read budgets.
 *
 * <p>Only connector-private options are added; existing connector contracts remain unchanged.
 */
final class EmploymentHeroSourceOptions {
    static final Option<String> CLIENT_ID =
            Options.key("client_id")
                    .stringType()
                    .noDefaultValue()
                    .withDescription("Native OAuth application client ID.");
    static final Option<String> CLIENT_SECRET =
            Options.key("client_secret")
                    .stringType()
                    .noDefaultValue()
                    .withDescription(
                            "Native OAuth application secret sent only in the token form body.");
    static final Option<String> REFRESH_TOKEN =
            Options.key("refresh_token")
                    .stringType()
                    .noDefaultValue()
                    .withDescription(
                            "Reusable refresh-token seed obtained through the native OAuth consent flow.");
    static final Option<List<String>> RESOURCES =
            Options.key("resources")
                    .listType()
                    .defaultValue(EmploymentHeroResource.names())
                    .withDescription("Nonempty distinct selected native read collections.");
    static final Option<List<String>> ORGANISATION_IDS =
            Options.key("organisation_ids")
                    .listType()
                    .defaultValue(java.util.Collections.emptyList())
                    .withDescription(
                            "Optional canonical UUID organisation selection; empty reads every accessible organisation.");
    static final Option<List<String>> EMPLOYEE_IDS =
            Options.key("employee_ids")
                    .listType()
                    .defaultValue(java.util.Collections.emptyList())
                    .withDescription(
                            "Optional canonical UUID employee selection inside selected organisations; empty reads all discovered employees.");

    static final Option<Integer> PAGE_SIZE =
            Options.key("page_size")
                    .intType()
                    .defaultValue(20)
                    .withDescription("Native item_per_page from 1 to 100.");
    static final Option<Integer> MAX_PAGES =
            Options.key("max_pages_per_resource")
                    .intType()
                    .defaultValue(10000)
                    .withDescription(
                            "Maximum native pages per resource and parent, from 1 to 100000.");
    static final Option<Integer> MAX_SUBJECTS =
            Options.key("max_subjects")
                    .intType()
                    .defaultValue(10000)
                    .withDescription(
                            "Maximum total discovered organisation and employee identities, from 1 to 100000.");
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
                            "Whole-page OAuth/read/validation deadline, up to 600000 milliseconds.");
    static final Option<Integer> RETRIES =
            Options.key("max_retries")
                    .intType()
                    .defaultValue(3)
                    .withDescription(
                            "Additional eligible attempts, from 0 to 8; ambiguous token POSTs are not replayed.");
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
                .required(CLIENT_ID, CLIENT_SECRET, REFRESH_TOKEN)
                .optional(
                        RESOURCES,
                        ORGANISATION_IDS,
                        EMPLOYEE_IDS,
                        PAGE_SIZE,
                        MAX_PAGES,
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

    private EmploymentHeroSourceOptions() {}
}
