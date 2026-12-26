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

package org.apache.seatunnel.connectors.seatunnel.dust;

import org.apache.seatunnel.api.configuration.Option;
import org.apache.seatunnel.api.configuration.Options;

/**
 * Defines read-only Dust analytics export settings.
 *
 * <p>The resource selects a daily series or a whole-range aggregate.
 */
final class DustSourceOptions {
    static final Option<String> TOKEN =
            Options.key("token")
                    .stringType()
                    .noDefaultValue()
                    .withDescription("Dust workspace API key with admin scope.");

    static final Option<String> WORKSPACE_ID =
            Options.key("workspace_id")
                    .stringType()
                    .noDefaultValue()
                    .withDescription("Dust workspace identifier shown in the workspace URL.");

    static final Option<String> REGION =
            Options.key("region")
                    .stringType()
                    .defaultValue("us")
                    .withDescription("Workspace API region, either us or eu.");

    static final Option<String> RESOURCE =
            Options.key("resource")
                    .stringType()
                    .noDefaultValue()
                    .withDescription("Analytics export table.");

    static final Option<String> START_DATE =
            Options.key("start_date")
                    .stringType()
                    .noDefaultValue()
                    .withDescription("Inclusive UTC start date in YYYY-MM-DD format.");

    static final Option<String> END_DATE =
            Options.key("end_date")
                    .stringType()
                    .noDefaultValue()
                    .withDescription(
                            "Inclusive UTC end date in YYYY-MM-DD format. Defaults to yesterday.");

    static final Option<Integer> MAX_DAYS =
            Options.key("max_days")
                    .intType()
                    .defaultValue(3660)
                    .withDescription("Maximum inclusive dates per export job, from 1 to 36600.");

    static final Option<Integer> MAX_ROWS_PER_EXPORT =
            Options.key("max_rows_per_export")
                    .intType()
                    .defaultValue(50000)
                    .withDescription("Maximum rows in one JSON array, from 1 to 100000.");

    static final Option<Integer> CONNECT_TIMEOUT_MS =
            Options.key("connect_timeout_ms")
                    .intType()
                    .defaultValue(10000)
                    .withDescription("TCP connection timeout in milliseconds.");

    static final Option<Integer> READ_TIMEOUT_MS =
            Options.key("read_timeout_ms")
                    .intType()
                    .defaultValue(30000)
                    .withDescription("Socket read timeout in milliseconds.");

    static final Option<Integer> REQUEST_DEADLINE_MS =
            Options.key("request_deadline_ms")
                    .intType()
                    .defaultValue(120000)
                    .withDescription("Deadline for one request and its retries in milliseconds.");

    static final Option<Integer> MAX_ATTEMPTS =
            Options.key("max_attempts")
                    .intType()
                    .defaultValue(4)
                    .withDescription("Maximum read attempts including the first.");

    static final Option<Integer> MAX_RESPONSE_BYTES =
            Options.key("max_response_bytes")
                    .intType()
                    .defaultValue(8388608)
                    .withDescription(
                            "Independent compressed and decompressed response byte limits.");

    static final Option<String> TLS_TRUST_CERTIFICATE =
            Options.key("tls_trust_certificate")
                    .stringType()
                    .noDefaultValue()
                    .withDescription("Absolute worker path to a PEM or DER trust anchor.");

    private DustSourceOptions() {}
}
