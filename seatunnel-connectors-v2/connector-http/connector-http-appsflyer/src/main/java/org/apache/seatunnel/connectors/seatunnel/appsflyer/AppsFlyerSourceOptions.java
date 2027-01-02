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

package org.apache.seatunnel.connectors.seatunnel.appsflyer;

import org.apache.seatunnel.api.configuration.Option;
import org.apache.seatunnel.api.configuration.Options;

import java.util.Collections;
import java.util.List;

final class AppsFlyerSourceOptions {
    static final Option<String> TOKEN =
            Options.key("token")
                    .stringType()
                    .noDefaultValue()
                    .withDescription("AppsFlyer Pull API v2 bearer token.");
    static final Option<String> APP_ID =
            Options.key("app_id")
                    .stringType()
                    .noDefaultValue()
                    .withDescription("AppsFlyer application ID.");
    static final Option<String> START_DATE =
            Options.key("start_date")
                    .stringType()
                    .noDefaultValue()
                    .withDescription("Inclusive report start date or raw report timestamp.");
    static final Option<String> END_DATE =
            Options.key("end_date")
                    .stringType()
                    .noDefaultValue()
                    .withDescription("Exclusive report end date or raw report timestamp.");
    static final Option<String> TIMEZONE =
            Options.key("timezone")
                    .stringType()
                    .defaultValue("UTC")
                    .withDescription("IANA timezone matching the AppsFlyer app setting.");
    static final Option<List<String>> RESOURCES =
            Options.key("resources")
                    .listType()
                    .defaultValue(AppsFlyerResource.names())
                    .withDescription("AppsFlyer resource views to emit.");
    static final Option<String> API_URL =
            Options.key("api_url")
                    .stringType()
                    .defaultValue("https://" + AppsFlyerConfig.HOST)
                    .withDescription("HTTPS origin of the AppsFlyer Pull API.");
    static final Option<List<String>> DOWNLOAD_ORIGINS =
            Options.key("download_origins")
                    .listType()
                    .defaultValue(Collections.emptyList())
                    .withDescription("Explicit HTTPS origins for delegated report downloads.");
    static final Option<Integer> MAX_WINDOW_RECORDS =
            Options.key("max_window_records")
                    .intType()
                    .defaultValue(100000)
                    .withDescription(
                            "Threshold for splitting raw input or expanded output records within a request window.");
    static final Option<Integer> MAX_RESPONSE_BYTES =
            Options.key("max_response_bytes")
                    .intType()
                    .defaultValue(33554432)
                    .withDescription(
                            "Independent encoded and decoded byte limits per report response.");
    static final Option<Integer> MAX_BUFFER_BYTES =
            Options.key("max_buffer_bytes")
                    .intType()
                    .defaultValue(33554432)
                    .withDescription("UTF-8 payload byte limit for one validated output batch.");
    static final Option<Integer> MAX_FIELD_CHARS =
            Options.key("max_field_chars")
                    .intType()
                    .defaultValue(262144)
                    .withDescription("Maximum characters in a single CSV field.");
    static final Option<Integer> MAX_REQUESTS =
            Options.key("max_requests")
                    .intType()
                    .defaultValue(1000)
                    .withDescription(
                            "Maximum HTTP attempts including downloads and retries per reader execution.");
    static final Option<Integer> CONNECT_TIMEOUT =
            Options.key("connect_timeout_ms")
                    .intType()
                    .defaultValue(10000)
                    .withDescription("TCP connection timeout in milliseconds.");
    static final Option<Integer> READ_TIMEOUT =
            Options.key("read_timeout_ms")
                    .intType()
                    .defaultValue(15000)
                    .withDescription(
                            "TLS handshake and response inactivity timeout in milliseconds.");
    static final Option<Integer> REQUEST_TIMEOUT =
            Options.key("request_timeout_ms")
                    .intType()
                    .defaultValue(120000)
                    .withDescription(
                            "Total request budget including download redirects and retries.");
    static final Option<Integer> MAX_ATTEMPTS =
            Options.key("max_attempts")
                    .intType()
                    .defaultValue(3)
                    .withDescription("Maximum attempts per window including the first.");

    private AppsFlyerSourceOptions() {}
}
