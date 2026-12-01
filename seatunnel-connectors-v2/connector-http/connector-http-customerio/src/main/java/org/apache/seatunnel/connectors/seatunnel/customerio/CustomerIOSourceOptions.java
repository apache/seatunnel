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

package org.apache.seatunnel.connectors.seatunnel.customerio;

import org.apache.seatunnel.api.configuration.Option;
import org.apache.seatunnel.api.configuration.Options;

import java.util.List;

/**
 * Options for the separate Customer.io App and Track API credentials and operations.
 *
 * <p>Credential keys use the engine's existing sensitive option names.
 */
final class CustomerIOSourceOptions {
    static final String NAME = "CustomerIO";
    static final Option<String> TOKEN = text("token", "Customer.io App API bearer key.");
    static final Option<String> USERNAME = text("username", "Customer.io Track API Site ID.");
    static final Option<String> PASSWORD = text("password", "Customer.io Track API key.");
    static final Option<String> RESOURCE = text("resource", "App API resource to read.");
    static final Option<String> OPERATION =
            text("operation", "Track API operation: person_identify or person_event.");
    static final Option<String> REGION =
            Options.key("region")
                    .stringType()
                    .defaultValue("US")
                    .withDescription("Customer.io workspace region: US or EU.");
    static final Option<String> START_DATE =
            text("start_date", "First UTC timestamp, inclusive, for a dated resource.");
    static final Option<String> END_DATE =
            text("end_date", "Last UTC timestamp, inclusive, for a dated resource.");
    static final Option<Long> PREVIOUS_WATERMARK =
            Options.key("previous_watermark")
                    .longType()
                    .noDefaultValue()
                    .withDescription("Epoch-second watermark from an earlier dated read.");
    static final Option<Integer> MESSAGE_LOOKBACK =
            integer(
                    "messages_lookback_days",
                    30,
                    "Message metrics lookback from a prior watermark.");
    static final Option<Integer> ACTIVITY_LOOKBACK =
            integer("activities_lookback_days", 7, "Activity lookback from a prior watermark.");
    static final Option<List<String>> DOMAINS =
            Options.key("esp_suppression_domains")
                    .listType()
                    .defaultValue(List.of())
                    .withDescription("Optional sending domains for ESP suppression lists.");
    static final Option<Integer> PAGE_SIZE =
            Options.key("page_size")
                    .intType()
                    .noDefaultValue()
                    .withDescription(
                            "Optional requested size for paged resources that accept a limit.");
    static final Option<Integer> MAX_PAGES =
            integer(
                    "max_pages",
                    10000,
                    "Total read requests across pages, groups, and partitions.");
    static final Option<Integer> BATCH_SIZE =
            integer("batch_size", 100, "Maximum entries in a Track API batch.");
    static final Option<Integer> CONNECT_TIMEOUT =
            integer("connect_timeout_ms", 10000, "TCP connection timeout in milliseconds.");
    static final Option<Integer> READ_TIMEOUT =
            integer("read_timeout_ms", 30000, "Socket read timeout in milliseconds.");
    static final Option<Integer> DEADLINE =
            integer("request_deadline_ms", 120000, "Deadline for one request including retries.");
    static final Option<Integer> ATTEMPTS =
            integer(
                    "max_attempts",
                    4,
                    "Maximum attempts per App API request, including the first.");
    static final Option<Integer> MAX_BYTES =
            integer(
                    "max_response_bytes",
                    8388608,
                    "Independent wire and decoded response byte limits.");
    static final Option<String> TRUST =
            text(
                    "tls_trust_certificate",
                    "Worker-local absolute path to a PEM or DER trust anchor.");

    private CustomerIOSourceOptions() {}

    private static Option<String> text(String key, String description) {
        return Options.key(key).stringType().noDefaultValue().withDescription(description);
    }

    private static Option<Integer> integer(String key, int defaultValue, String description) {
        return Options.key(key).intType().defaultValue(defaultValue).withDescription(description);
    }
}
