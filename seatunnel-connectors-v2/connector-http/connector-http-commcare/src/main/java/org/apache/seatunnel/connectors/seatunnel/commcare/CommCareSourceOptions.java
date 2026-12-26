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
package org.apache.seatunnel.connectors.seatunnel.commcare;

import org.apache.seatunnel.api.configuration.Option;
import org.apache.seatunnel.api.configuration.Options;

import java.util.List;

final class CommCareSourceOptions {
    static final Option<String> USERNAME =
            Options.key("username")
                    .stringType()
                    .noDefaultValue()
                    .withDescription("CommCare web username that owns the API key.");

    static final Option<String> TOKEN =
            Options.key("token")
                    .stringType()
                    .noDefaultValue()
                    .withDescription("CommCare API key for the selected project.");

    static final Option<String> PROJECT =
            Options.key("project_space")
                    .stringType()
                    .noDefaultValue()
                    .withDescription("CommCare project space slug.");

    static final Option<String> APPLICATION =
            Options.key("app_id")
                    .stringType()
                    .noDefaultValue()
                    .withDescription("Application whose form XML namespaces define the scan.");

    static final Option<String> START =
            Options.key("start_date")
                    .stringType()
                    .noDefaultValue()
                    .withDescription("Inclusive RFC 3339 indexed_on lower bound.");

    static final Option<String> END =
            Options.key("end_date")
                    .stringType()
                    .noDefaultValue()
                    .withDescription(
                            "Exclusive RFC 3339 indexed_on upper bound. Defaults to the scan start time.");

    static final Option<List<String>> RESOURCES =
            Options.key("resources")
                    .listType()
                    .defaultValue(List.of("forms", "cases"))
                    .withDescription(
                            "Emitted resources, forms and cases. Cases always read their form IDs first.");

    static final Option<String> ENDPOINT =
            Options.key("endpoint")
                    .stringType()
                    .defaultValue("https://www.commcarehq.org")
                    .withDescription("HTTPS origin of the CommCare HQ deployment.");

    static final Option<String> TRUST =
            Options.key("trust_certificate")
                    .stringType()
                    .noDefaultValue()
                    .withDescription("Optional worker-local X.509 PEM file for this origin.");

    static final Option<Integer> FORM_LIMIT =
            Options.key("form_page_size")
                    .intType()
                    .defaultValue(500)
                    .withDescription("Maximum form records per requested page.");

    static final Option<Integer> CASE_LIMIT =
            Options.key("case_page_size")
                    .intType()
                    .defaultValue(1000)
                    .withDescription("Maximum case records per requested page.");

    static final Option<Integer> WINDOW =
            Options.key("max_window_rows")
                    .intType()
                    .defaultValue(10000)
                    .withDescription(
                            "Offset budget for a native API time window before dividing it.");

    static final Option<Integer> IDS =
            Options.key("max_form_ids")
                    .intType()
                    .defaultValue(100000)
                    .withDescription("Maximum form IDs retained for the case intersection.");

    static final Option<Integer> REQUESTS =
            Options.key("max_requests")
                    .intType()
                    .defaultValue(10000)
                    .withDescription(
                            "Maximum committed API responses including discovery and subdivisions.");

    static final Option<Integer> ATTEMPTS =
            Options.key("max_attempts")
                    .intType()
                    .defaultValue(4)
                    .withDescription("Maximum attempts for one GET, including the first attempt.");

    static final Option<Integer> INTERVAL =
            Options.key("min_request_interval_ms")
                    .intType()
                    .defaultValue(100)
                    .withDescription("Worker-local spacing after each HTTP attempt completes.");

    static final Option<Integer> TIMEOUT =
            Options.key("request_timeout_ms")
                    .intType()
                    .defaultValue(30000)
                    .withDescription("Request deadline including pacing, retries and decoding.");

    static final Option<Integer> MAX_BYTES =
            Options.key("max_response_bytes")
                    .intType()
                    .defaultValue(8388608)
                    .withDescription("Maximum decoded JSON bytes per response.");

    private CommCareSourceOptions() {}
}
