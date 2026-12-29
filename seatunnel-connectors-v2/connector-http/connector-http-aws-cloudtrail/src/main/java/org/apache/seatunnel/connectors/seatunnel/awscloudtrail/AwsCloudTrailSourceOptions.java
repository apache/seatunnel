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

package org.apache.seatunnel.connectors.seatunnel.awscloudtrail;

import org.apache.seatunnel.api.configuration.Option;
import org.apache.seatunnel.api.configuration.Options;

final class AwsCloudTrailSourceOptions {
    static final Option<String> ACCESS_KEY =
            Options.key("access_key")
                    .stringType()
                    .noDefaultValue()
                    .withDescription("AWS access key ID.");
    static final Option<String> SECRET_KEY =
            Options.key("secret_key")
                    .stringType()
                    .noDefaultValue()
                    .withDescription("AWS secret access key.");
    static final Option<String> SECURITY_TOKEN =
            setting("security_token", "", "AWS session token for temporary credentials.");
    static final Option<String> REGION =
            setting("region", "us-east-1", "CloudTrail control plane region.");
    static final Option<String> START_DATE =
            setting(
                    "start_date",
                    "",
                    "Inclusive UTC date or second-precision ISO offset timestamp.");
    static final Option<String> END_DATE =
            setting("end_date", "", "Inclusive UTC date or second-precision ISO offset timestamp.");
    static final Option<String> FILTER_KEY =
            setting("lookup_attribute_key", "", "Optional supported LookupEvents attribute key.");
    static final Option<String> FILTER_VALUE =
            setting("lookup_attribute_value", "", "Value for the one optional lookup filter.");
    static final Option<Integer> PAGE_SIZE =
            integer("page_size", 50, "Maximum events to request per page.");
    static final Option<Integer> MAX_PAGES =
            integer("max_pages", 2000, "Maximum completed pages for a lookup window.");
    static final Option<Integer> MAX_RESPONSE_BYTES =
            integer("max_response_bytes", 8388608, "Separate wire and decoded response limits.");
    static final Option<Integer> CONNECT_TIMEOUT =
            integer("connect_timeout_ms", 10000, "TCP connection timeout in milliseconds.");
    static final Option<Integer> READ_TIMEOUT =
            integer(
                    "read_timeout_ms",
                    15000,
                    "TLS handshake and inactivity timeout in milliseconds.");
    static final Option<Integer> REQUEST_TIMEOUT =
            integer(
                    "request_timeout_ms",
                    60000,
                    "Per-page HTTPS deadline including pacing and retries.");
    static final Option<Integer> MAX_ATTEMPTS =
            integer("max_attempts", 3, "Total attempts for retryable HTTP status responses.");

    private AwsCloudTrailSourceOptions() {}

    private static Option<String> setting(String key, String defaultValue, String description) {
        return Options.key(key)
                .stringType()
                .defaultValue(defaultValue)
                .withDescription(description);
    }

    private static Option<Integer> integer(String key, int defaultValue, String description) {
        return Options.key(key).intType().defaultValue(defaultValue).withDescription(description);
    }
}
