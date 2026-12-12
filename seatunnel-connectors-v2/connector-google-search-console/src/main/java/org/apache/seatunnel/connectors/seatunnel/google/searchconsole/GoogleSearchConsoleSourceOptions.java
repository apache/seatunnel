/*
 * Licensed to the Apache Software Foundation (ASF) under one or more
 * contributor license agreements.  See the NOTICE file distributed with
 * this work for additional information regarding copyright ownership.
 * The ASF licenses this file to You under the Apache License, Version 2.0
 * (the "License"); you may not use this file except in compliance with
 * the License. You may obtain a copy of the License at
 *
 *    http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package org.apache.seatunnel.connectors.seatunnel.google.searchconsole;

import org.apache.seatunnel.api.configuration.Option;
import org.apache.seatunnel.api.configuration.Options;

import java.util.Arrays;
import java.util.Collections;
import java.util.List;

public final class GoogleSearchConsoleSourceOptions {
    private GoogleSearchConsoleSourceOptions() {}

    public static final Option<String> SITE =
            Options.key("site")
                    .stringType()
                    .noDefaultValue()
                    .withDescription(
                            "Search Console property: a URL-prefix property such as https://www.example.com/ or a Domain property such as sc-domain:example.com.");
    public static final Option<String> START_DATE =
            Options.key("start_date")
                    .stringType()
                    .noDefaultValue()
                    .withDescription(
                            "Inclusive absolute start date, yyyy-MM-dd in Pacific Time as the API requires.");
    public static final Option<String> END_DATE =
            Options.key("end_date")
                    .stringType()
                    .noDefaultValue()
                    .withDescription(
                            "Inclusive absolute end date, yyyy-MM-dd in Pacific Time as the API requires.");
    public static final Option<List<String>> DIMENSIONS =
            Options.key("dimensions")
                    .listType()
                    .defaultValue(Collections.emptyList())
                    .withDescription(
                            "Ordered grouping dimensions from date, query, page, device, country and searchAppearance; unique, at most 6.");
    public static final Option<String> SEARCH_TYPE =
            Options.key("search_type")
                    .stringType()
                    .defaultValue("web")
                    .withDescription(
                            "Search result type sent as the API type field: web, image, video, news, discover or googleNews.");
    public static final Option<String> DATA_STATE =
            Options.key("data_state")
                    .stringType()
                    .defaultValue("final")
                    .withDescription(
                            "final returns only finalized data; all also includes fresh data whose later revisions may change values.");
    public static final Option<Integer> WINDOW_DAYS =
            Options.key("window_days")
                    .intType()
                    .defaultValue(1)
                    .withDescription(
                            "Days per query window when the date dimension is grouped; 1 follows Google's one-query-per-day guidance, 1 to 366.");
    public static final Option<String> KEY_FILE =
            Options.key("service_account_key_file")
                    .stringType()
                    .noDefaultValue()
                    .withDescription(
                            "Trusted service account JSON file available on the worker; mutually exclusive with emulator_url.");
    public static final Option<String> EMULATOR_URL =
            Options.key("emulator_url")
                    .stringType()
                    .noDefaultValue()
                    .withDescription(
                            "Explicit HTTP mock server origin. Disables authentication; never use for Search Console.");
    public static final Option<Integer> ROW_LIMIT =
            Options.key("row_limit")
                    .intType()
                    .defaultValue(1000)
                    .withDescription("Rows requested per page, the API valid range is 1 to 25000.");
    public static final Option<Integer> MAX_ROWS =
            Options.key("max_report_rows")
                    .intType()
                    .defaultValue(1000000)
                    .withDescription(
                            "Fail, never truncate, if rows across the whole report exceed this bound (1 to 10000000).");
    public static final Option<Integer> MAX_BYTES =
            Options.key("max_response_bytes")
                    .intType()
                    .defaultValue(4194304)
                    .withDescription("Maximum response bytes per page, 1024 to 16777216.");
    public static final Option<Integer> TIMEOUT =
            Options.key("request_timeout_ms")
                    .intType()
                    .defaultValue(30000)
                    .withDescription(
                            "Total HTTP request deadline including response body, 100 to 120000 ms.");
    public static final Option<Integer> REPORT_TIMEOUT =
            Options.key("report_timeout_ms")
                    .intType()
                    .defaultValue(600000)
                    .withDescription(
                            "Whole report deadline checked between rows/requests, 100 to 3600000 ms.");
    public static final Option<Integer> RETRIES =
            Options.key("max_retries")
                    .intType()
                    .defaultValue(3)
                    .withDescription(
                            "Additional attempts per report page for 429, 500, 502, 503, 504 or transport failure, 0 to 5.");
    public static final Option<Integer> BACKOFF =
            Options.key("max_retry_wait_ms")
                    .intType()
                    .defaultValue(30000)
                    .withDescription(
                            "Maximum retry wait, 1000 to 120000 ms. Longer Retry-After fails the job instead of retrying early.");

    static final List<String> DIMENSION_NAMES =
            Collections.unmodifiableList(
                    Arrays.asList(
                            "date", "query", "page", "device", "country", "searchAppearance"));
    static final List<String> SEARCH_TYPES =
            Collections.unmodifiableList(
                    Arrays.asList("web", "image", "video", "news", "discover", "googleNews"));
    static final List<String> DATA_STATES =
            Collections.unmodifiableList(Arrays.asList("final", "all"));
}
