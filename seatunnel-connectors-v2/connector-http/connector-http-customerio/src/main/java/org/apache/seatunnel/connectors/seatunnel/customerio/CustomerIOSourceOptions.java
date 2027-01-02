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

import static org.apache.seatunnel.connectors.seatunnel.customerio.CustomerIOOptions.integer;
import static org.apache.seatunnel.connectors.seatunnel.customerio.CustomerIOOptions.text;

/** App API read options. */
final class CustomerIOSourceOptions {
    static final Option<String> TOKEN = text("token", "Customer.io App API bearer key.");

    static final Option<String> RESOURCE = text("resource", "App API resource to read.");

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

    static final Option<Integer> ATTEMPTS =
            integer(
                    "max_attempts",
                    4,
                    "Maximum attempts per App API request, including the first.");

    private CustomerIOSourceOptions() {}
}
