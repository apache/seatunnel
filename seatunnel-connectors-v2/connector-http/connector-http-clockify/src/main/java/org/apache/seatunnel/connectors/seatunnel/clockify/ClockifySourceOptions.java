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
package org.apache.seatunnel.connectors.seatunnel.clockify;

import org.apache.seatunnel.api.configuration.Option;
import org.apache.seatunnel.api.configuration.Options;

import java.util.List;

final class ClockifySourceOptions {
    static final Option<String> ACCESS_KEY =
            Options.key("access_key")
                    .stringType()
                    .noDefaultValue()
                    .withDescription("Clockify API key for the selected workspace.");

    static final Option<String> WORKSPACE_ID =
            Options.key("workspace_id")
                    .stringType()
                    .noDefaultValue()
                    .withDescription("Clockify workspace identifier.");

    static final Option<List<String>> RESOURCES =
            Options.key("resources")
                    .listType()
                    .noDefaultValue()
                    .withDescription("Clockify workspace collections to export.");

    static final Option<String> REGION =
            Options.key("region")
                    .stringType()
                    .defaultValue("global")
                    .withDescription("Documented API region: global, euc1, use2, euw2, or apse2.");

    static final Option<Boolean> INCLUDE_LIMITED =
            Options.key("include_limited_users")
                    .booleanType()
                    .defaultValue(true)
                    .withDescription("Include the separate LIMITED account-status user list.");

    static final Option<Integer> PAGE_SIZE =
            Options.key("page_size")
                    .intType()
                    .defaultValue(50)
                    .withDescription("Requested rows per native Clockify page.");

    static final Option<Integer> MAX_REQUESTS =
            Options.key("max_requests")
                    .intType()
                    .defaultValue(10000)
                    .withDescription("Maximum committed top-level and child pages in a scan.");

    static final Option<Integer> MAX_ATTEMPTS =
            Options.key("max_attempts")
                    .intType()
                    .defaultValue(4)
                    .withDescription("Maximum attempts per page, including the initial GET.");

    static final Option<Integer> REQUEST_INTERVAL =
            Options.key("min_request_interval_ms")
                    .intType()
                    .defaultValue(50)
                    .withDescription(
                            "Minimum worker-local delay after each HTTP attempt in milliseconds.");

    static final Option<Integer> TIMEOUT =
            Options.key("request_timeout_ms")
                    .intType()
                    .defaultValue(30000)
                    .withDescription(
                            "Page deadline including spacing, retries, transfer, and decoding.");

    static final Option<Integer> MAX_BYTES =
            Options.key("max_response_bytes")
                    .intType()
                    .defaultValue(8388608)
                    .withDescription("Maximum decoded response bytes per page.");

    static final Option<String> TRUST_CERTIFICATE =
            Options.key("trust_certificate")
                    .stringType()
                    .noDefaultValue()
                    .withDescription(
                            "Optional worker-local X.509 PEM trust file for the fixed region.");

    private ClockifySourceOptions() {}
}
