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
package org.apache.seatunnel.connectors.seatunnel.awinadvertiser;

import org.apache.seatunnel.api.configuration.Option;
import org.apache.seatunnel.api.configuration.Options;
import org.apache.seatunnel.api.configuration.util.OptionRule;

import java.util.List;
import java.util.Map;

/** Configuration options and validation rule for the Awin source. */
final class AwinSourceOptions {
    static final Option<String> TOKEN =
            Options.key("token")
                    .stringType()
                    .noDefaultValue()
                    .withDescription("Awin user-scoped personal or classic API token.");
    static final Option<List<String>> RESOURCES =
            Options.key("resources")
                    .listType()
                    .noDefaultValue()
                    .withDescription("Ordered advertiser resources to read.");
    static final Option<Long> ADVERTISER_ID =
            Options.key("advertiser_id")
                    .longType()
                    .noDefaultValue()
                    .withDescription(
                            "Advertiser program ID, required for advertiser-scoped resources.");
    static final Option<String> START =
            Options.key("start_date")
                    .stringType()
                    .noDefaultValue()
                    .withDescription(
                            "Inclusive first UTC date for windowed reports and transactions.");
    static final Option<String> END =
            Options.key("end_date")
                    .stringType()
                    .noDefaultValue()
                    .withDescription("Inclusive final UTC date. Defaults to the current UTC date.");
    static final Option<List<String>> REGIONS =
            Options.key("regions")
                    .listType()
                    .defaultValue(List.of())
                    .withDescription("Distinct Awin network regions for the creative report.");
    static final Option<Map<String, String>> RESUME_FROM =
            Options.key("resume_from")
                    .mapType()
                    .defaultValue(Map.of())
                    .withDescription("Previous UTC date per dated resource or creative region.");
    static final Option<Integer> LOOKBACK =
            Options.key("lookback_days")
                    .intType()
                    .defaultValue(0)
                    .withDescription("Days to reread before each explicit resume_from date.");
    static final Option<Integer> CAMPAIGN_DAYS =
            Options.key("campaign_window_days")
                    .intType()
                    .defaultValue(400)
                    .withDescription("Maximum inclusive dates per campaign report request.");
    static final Option<Integer> TRANSACTION_DAYS =
            Options.key("transaction_window_days")
                    .intType()
                    .defaultValue(31)
                    .withDescription("Maximum inclusive UTC dates per transaction request.");
    static final Option<Integer> REQUESTS_PER_MINUTE =
            Options.key("requests_per_minute")
                    .intType()
                    .defaultValue(20)
                    .withDescription("Per-reader legacy API attempts within a rolling minute.");
    static final Option<Integer> MAX_WINDOWS =
            Options.key("max_requests")
                    .intType()
                    .defaultValue(10000)
                    .withDescription("Maximum logical report or catalog requests per scan.");
    static final Option<Integer> MAX_ATTEMPTS =
            Options.key("max_attempts")
                    .intType()
                    .defaultValue(4)
                    .withDescription("Total attempts per retryable provider request.");
    static final Option<Integer> TIMEOUT =
            Options.key("request_timeout_ms")
                    .intType()
                    .defaultValue(90000)
                    .withDescription(
                            "Deadline per logical read covering pacing, retries and the response.");
    static final Option<Integer> MAX_BYTES =
            Options.key("max_response_bytes")
                    .intType()
                    .defaultValue(8388608)
                    .withDescription("Maximum decoded bytes for one successful response.");
    static final Option<String> ENDPOINT =
            Options.key("endpoint")
                    .stringType()
                    .noDefaultValue()
                    .withDescription(
                            "Optional custom HTTPS origin paired with a PEM trust anchor.");
    static final Option<String> TRUST_CERTIFICATE =
            Options.key("trust_certificate")
                    .stringType()
                    .noDefaultValue()
                    .withDescription(
                            "Worker-local PEM trust anchor for the configured HTTPS origin.");

    static OptionRule rules() {
        return OptionRule.builder()
                .required(TOKEN, RESOURCES)
                .optional(
                        ADVERTISER_ID,
                        START,
                        END,
                        REGIONS,
                        RESUME_FROM,
                        LOOKBACK,
                        CAMPAIGN_DAYS,
                        TRANSACTION_DAYS,
                        REQUESTS_PER_MINUTE,
                        MAX_WINDOWS,
                        MAX_ATTEMPTS,
                        TIMEOUT,
                        MAX_BYTES,
                        ENDPOINT,
                        TRUST_CERTIFICATE)
                .build();
    }

    private AwinSourceOptions() {}
}
