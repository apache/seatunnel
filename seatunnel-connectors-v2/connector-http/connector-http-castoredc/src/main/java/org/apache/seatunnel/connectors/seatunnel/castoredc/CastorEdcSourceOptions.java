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
package org.apache.seatunnel.connectors.seatunnel.castoredc;

import org.apache.seatunnel.api.configuration.Option;
import org.apache.seatunnel.api.configuration.Options;
import org.apache.seatunnel.api.configuration.util.OptionRule;

import java.util.List;

/** Declares the CastorEdc source options shared by planning and runtime validation. */
final class CastorEdcSourceOptions {
    static final Option<String> CLIENT_ID =
            Options.key("auth_client_id")
                    .stringType()
                    .noDefaultValue()
                    .withDescription("Castor OAuth client ID.");
    static final Option<String> CLIENT_SECRET =
            Options.key("auth_client_secret")
                    .stringType()
                    .noDefaultValue()
                    .withDescription("Castor OAuth client secret.");
    static final Option<List<String>> RESOURCES =
            Options.key("resources")
                    .listType()
                    .noDefaultValue()
                    .withDescription("One or more Castor EDC resources.");
    static final Option<String> REGION =
            Options.key("url_region")
                    .stringType()
                    .defaultValue("uk")
                    .withDescription("Study region: uk, eu, nl, us or au.");
    static final Option<String> START_DATE =
            Options.key("start_date")
                    .stringType()
                    .noDefaultValue()
                    .withDescription("Inclusive timestamp; required for audit_trial.");
    static final Option<String> END_DATE =
            Options.key("end_date")
                    .stringType()
                    .noDefaultValue()
                    .withDescription("Exclusive timestamp for supported time-windowed resources.");
    static final Option<String> TIME_ZONE =
            Options.key("legacy_timezone")
                    .stringType()
                    .defaultValue("UTC")
                    .withDescription(
                            "Time zone used only for provider timestamps without a zone or offset.");
    static final Option<Integer> AUDIT_PAGE_SIZE =
            Options.key("audit_page_size")
                    .intType()
                    .noDefaultValue()
                    .withDescription(
                            "Optional page_size for audit trail requests. Omitted by default.");
    static final Option<Integer> INTERVAL =
            Options.key("request_interval_ms")
                    .intType()
                    .defaultValue(1100)
                    .withDescription("Minimum interval between OAuth and data request starts.");
    static final Option<Integer> MAX_STUDIES =
            Options.key("max_studies")
                    .intType()
                    .defaultValue(10000)
                    .withDescription("Maximum study IDs retained for child traversal.");
    static final Option<Integer> MAX_REQUESTS =
            Options.key("max_requests")
                    .intType()
                    .defaultValue(100000)
                    .withDescription("Maximum successful page responses processed in a scan.");
    static final Option<Integer> MAX_ATTEMPTS =
            Options.key("max_attempts")
                    .intType()
                    .defaultValue(4)
                    .withDescription(
                            "Maximum attempts per page including the initial HTTPS request.");
    static final Option<Integer> TIMEOUT =
            Options.key("request_timeout_ms")
                    .intType()
                    .defaultValue(30000)
                    .withDescription(
                            "Total page acquisition budget in milliseconds, including retries.");
    static final Option<Integer> MAX_BYTES =
            Options.key("max_response_bytes")
                    .intType()
                    .defaultValue(8388608)
                    .withDescription("Maximum decoded bytes in one successful page response.");
    static final Option<String> ENDPOINT =
            Options.key("endpoint")
                    .stringType()
                    .noDefaultValue()
                    .withDescription(
                            "Custom HTTPS origin that requires a worker-local trust certificate.");
    static final Option<String> TRUST_CERTIFICATE =
            Options.key("trust_certificate")
                    .stringType()
                    .noDefaultValue()
                    .withDescription(
                            "Worker-local PEM certificate for the configured custom origin.");

    /** Exposes the required credentials and optional scan settings to the factory. */
    static OptionRule rules() {
        return OptionRule.builder()
                .required(CLIENT_ID, CLIENT_SECRET, RESOURCES)
                .optional(
                        REGION,
                        START_DATE,
                        END_DATE,
                        TIME_ZONE,
                        AUDIT_PAGE_SIZE,
                        INTERVAL,
                        MAX_STUDIES,
                        MAX_REQUESTS,
                        MAX_ATTEMPTS,
                        TIMEOUT,
                        MAX_BYTES,
                        ENDPOINT,
                        TRUST_CERTIFICATE)
                .build();
    }

    private CastorEdcSourceOptions() {}
}
