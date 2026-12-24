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

package org.apache.seatunnel.connectors.seatunnel.slack.config;

import org.apache.seatunnel.api.configuration.Option;
import org.apache.seatunnel.api.configuration.Options;

public final class SlackSourceOptions {

    public static final Option<String> TOKEN =
            Options.key("token")
                    .stringType()
                    .noDefaultValue()
                    .withDescription(
                            "Slack Bot OAuth Bearer token (e.g. xoxb-...) with required read scopes.");

    public static final Option<String> RESOURCE =
            Options.key("resource")
                    .stringType()
                    .defaultValue("conversations")
                    .withDescription(
                            "Slack discovery resource to read: 'conversations' (conversations.list) or 'users' (users.list).");

    public static final Option<String> TYPES =
            Options.key("types")
                    .stringType()
                    .defaultValue("public_channel")
                    .withDescription(
                            "Comma-separated channel types for conversations.list: public_channel, private_channel, mpim, im.");

    public static final Option<Boolean> EXCLUDE_ARCHIVED =
            Options.key("exclude_archived")
                    .booleanType()
                    .defaultValue(false)
                    .withDescription(
                            "Whether to exclude archived channels when reading conversations.");

    public static final Option<String> API_BASE_URL =
            Options.key("api_base_url")
                    .stringType()
                    .defaultValue("https://slack.com/api")
                    .withDescription("HTTPS base URL of the Slack Web API.");

    public static final Option<Integer> PAGE_SIZE =
            Options.key("page_size")
                    .intType()
                    .defaultValue(200)
                    .withDescription("Maximum items requested per page (limit), 1 to 1000.");

    public static final Option<Integer> MAX_PAGES =
            Options.key("max_pages")
                    .intType()
                    .defaultValue(10000)
                    .withDescription(
                            "Fail rather than truncate if the query requires more pages, 1 to 100000.");

    public static final Option<Integer> MAX_RETRIES =
            Options.key("max_retries")
                    .intType()
                    .defaultValue(3)
                    .withDescription(
                            "Additional attempts for transport failures and HTTP 429/500/502/503/504, 0 to 5.");

    public static final Option<Integer> RETRY_DELAY_MS =
            Options.key("retry_delay_ms")
                    .intType()
                    .defaultValue(1000)
                    .withDescription("Minimum retry delay in milliseconds, 1 to 60000.");

    public static final Option<Integer> REQUEST_TIMEOUT_MS =
            Options.key("request_timeout_ms")
                    .intType()
                    .defaultValue(30000)
                    .withDescription(
                            "Per-attempt HTTP connect/socket timeout and abort deadline in milliseconds, 1 to 120000.");

    public static final Option<Integer> MAX_RESPONSE_BYTES =
            Options.key("max_response_bytes")
                    .intType()
                    .defaultValue(8388608)
                    .withDescription(
                            "Maximum uncompressed response size in bytes, 1024 to 16777216.");

    public static final Option<Boolean> INCLUDE_RAW_JSON =
            Options.key("include_raw_json")
                    .booleanType()
                    .defaultValue(false)
                    .withDescription(
                            "Whether to append the raw_json column containing the full API object (opt-in to limit personal data exposure).");

    public static final Option<Boolean> MOCK_MODE =
            Options.key("mock_mode")
                    .booleanType()
                    .defaultValue(false)
                    .withDescription(
                            "Allow HTTP fixtures only with token=mock-token; never use with real credentials.");

    private SlackSourceOptions() {}
}
