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
package org.apache.seatunnel.connectors.seatunnel.facebookpages;

import org.apache.seatunnel.api.configuration.Option;
import org.apache.seatunnel.api.configuration.Options;
import org.apache.seatunnel.api.configuration.util.OptionRule;

import java.util.List;

/**
 * Defines explicit Graph token, field/metric and bounded export contracts.
 *
 * <p>No arbitrary origin or opaque credential-bearing pagination URL is accepted.
 */
final class FacebookPagesSourceOptions {
    static final Option<String> ACCESS_TOKEN =
            Options.key("access_token")
                    .stringType()
                    .noDefaultValue()
                    .withDescription("Page or User access token; sent only as a Bearer header.");
    static final Option<String> PAGE_ID =
            Options.key("page_id")
                    .stringType()
                    .noDefaultValue()
                    .withDescription("Page ID or username as one safe native path segment.");
    static final Option<String> TOKEN_TYPE =
            Options.key("token_type")
                    .stringType()
                    .defaultValue("page")
                    .withDescription(
                            "page uses the supplied Page token; user lazily exchanges it for the configured Page token.");
    static final Option<String> API_VERSION =
            Options.key("api_version")
                    .stringType()
                    .defaultValue("v26.0")
                    .withDescription("Explicit supported Graph API version, in vN.0 format.");
    static final Option<String> START_DATE =
            Options.key("start_date")
                    .stringType()
                    .noDefaultValue()
                    .withDescription(
                            "Optional inclusive Page Insights UTC start in YYYY-MM-DDTHH:mm:ssZ; enables at-most-90-day windows.");
    static final Option<String> END_DATE =
            Options.key("end_date")
                    .stringType()
                    .noDefaultValue()
                    .withDescription(
                            "Optional UTC upper bound for explicit date selections; omitted upper freezes at enumeration.");
    static final Option<String> POST_START =
            Options.key("post_start_date")
                    .stringType()
                    .noDefaultValue()
                    .withDescription(
                            "Optional native since bound for post output only; full feed is read when omitted.");
    static final Option<String> PERIOD =
            Options.key("page_insights_period")
                    .stringType()
                    .noDefaultValue()
                    .withDescription("Optional native Page Insights aggregation period.");
    static final Option<List<String>> PAGE_FIELDS =
            Options.key("page_fields")
                    .listType()
                    .defaultValue(List.of("id", "name"))
                    .withDescription("Native Page field names; id is always included.");
    static final Option<List<String>> POST_FIELDS =
            Options.key("post_fields")
                    .listType()
                    .defaultValue(List.of("id", "message", "created_time", "updated_time"))
                    .withDescription("Native post field names; id is always included.");
    static final Option<List<String>> PAGE_METRICS =
            Options.key("page_insights_metrics")
                    .listType()
                    .defaultValue(
                            List.of(
                                    "page_total_actions",
                                    "page_post_engagements",
                                    "page_fan_adds_by_paid_non_paid_unique",
                                    "page_media_view",
                                    "page_total_media_view_unique"))
                    .withDescription(
                            "Nonempty distinct native Page Insights metrics; deprecated/unsupported metrics fail.");
    static final Option<List<String>> POST_METRICS =
            Options.key("post_insights_metrics")
                    .listType()
                    .defaultValue(
                            List.of(
                                    "post_media_view",
                                    "post_total_media_view_unique",
                                    "post_clicks",
                                    "post_clicks_by_type",
                                    "post_reactions_by_type_total"))
                    .withDescription("Nonempty distinct native post Insights metrics.");
    static final Option<List<String>> VIDEO_METRICS =
            Options.key("video_insights_metrics")
                    .listType()
                    .defaultValue(
                            List.of(
                                    "total_video_views",
                                    "total_video_complete_views",
                                    "total_video_avg_time_watched",
                                    "total_video_view_total_time",
                                    "total_video_reactions_by_type_total"))
                    .withDescription("Nonempty distinct native video Insights metrics.");
    static final Option<List<String>> REEL_METRICS =
            Options.key("reel_insights_metrics")
                    .listType()
                    .defaultValue(
                            List.of(
                                    "blue_reels_play_count",
                                    "fb_reels_total_plays",
                                    "fb_reels_replay_count",
                                    "post_video_avg_time_watched",
                                    "post_video_view_time",
                                    "post_video_likes_by_reaction_type",
                                    "post_video_social_actions"))
                    .withDescription("Nonempty distinct native Reels Insights metrics.");
    static final Option<Integer> PAGE_SIZE =
            Options.key("page_size")
                    .intType()
                    .defaultValue(100)
                    .withDescription("Requested native edge limit, from 1 to 100.");
    static final Option<Integer> MAX_PAGES =
            Options.key("max_pages_per_resource")
                    .intType()
                    .defaultValue(10000)
                    .withDescription("Maximum pages per resource/parent/window, from 1 to 100000.");
    static final Option<Integer> MAX_PARENTS =
            Options.key("max_parents")
                    .intType()
                    .defaultValue(10000)
                    .withDescription(
                            "Maximum total discovered post/video/reel IDs, from 1 to 100000.");
    static final Option<Integer> MAX_WINDOWS =
            Options.key("max_windows")
                    .intType()
                    .defaultValue(10000)
                    .withDescription("Maximum Page Insights windows, from 1 to 100000.");
    static final Option<Integer> MAX_ROWS =
            Options.key("max_rows_per_response")
                    .intType()
                    .defaultValue(20000)
                    .withDescription("Raw node count cap per response, from 1 to 100000.");
    static final Option<List<String>> RESOURCES =
            Options.key("resources")
                    .listType()
                    .defaultValue(
                            java.util.Arrays.stream(FacebookPagesResource.values())
                                    .filter(r -> !r.hidden)
                                    .map(r -> r.key)
                                    .collect(java.util.stream.Collectors.toList()))
                    .withDescription("Nonempty distinct output families; defaults to all eight.");
    static final Option<Integer> MAX_BYTES =
            Options.key("max_response_bytes")
                    .intType()
                    .defaultValue(16777216)
                    .withDescription(
                            "Independent wire and decoded response byte caps, from 1024 to 67108864.");
    static final Option<Integer> CONNECT_TIMEOUT =
            Options.key("connect_timeout_ms")
                    .intType()
                    .defaultValue(10000)
                    .withDescription("TCP connect timeout, from 100 to 300000 milliseconds.");
    static final Option<Integer> REQUEST_TIMEOUT =
            Options.key("request_timeout_ms")
                    .intType()
                    .defaultValue(30000)
                    .withDescription(
                            "Per-attempt HTTPS deadline, from 100 to 300000 milliseconds.");
    static final Option<Integer> OPERATION_TIMEOUT =
            Options.key("operation_timeout_ms")
                    .intType()
                    .defaultValue(120000)
                    .withDescription(
                            "Whole-page read/retry/validation deadline, up to 600000 milliseconds.");
    static final Option<Integer> RETRIES =
            Options.key("max_retries")
                    .intType()
                    .defaultValue(3)
                    .withDescription("Additional eligible read attempts, from 0 to 8.");
    static final Option<Integer> RETRY_DELAY =
            Options.key("max_retry_delay_ms")
                    .intType()
                    .defaultValue(60000)
                    .withDescription(
                            "Maximum accepted retry wait, from 250 to 600000 milliseconds.");
    static final Option<String> TRUST =
            Options.key("tls_trust_certificate")
                    .stringType()
                    .noDefaultValue()
                    .withDescription(
                            "Optional source-local single inline PEM or Base64 DER X.509 certificate.");

    static OptionRule rule() {
        return OptionRule.builder()
                .required(ACCESS_TOKEN, PAGE_ID)
                .optional(
                        TOKEN_TYPE,
                        API_VERSION,
                        START_DATE,
                        END_DATE,
                        POST_START,
                        PERIOD,
                        PAGE_FIELDS,
                        POST_FIELDS,
                        PAGE_METRICS,
                        POST_METRICS,
                        VIDEO_METRICS,
                        REEL_METRICS,
                        PAGE_SIZE,
                        MAX_PAGES,
                        MAX_PARENTS,
                        MAX_WINDOWS,
                        MAX_ROWS,
                        RESOURCES,
                        MAX_BYTES,
                        CONNECT_TIMEOUT,
                        REQUEST_TIMEOUT,
                        OPERATION_TIMEOUT,
                        RETRIES,
                        RETRY_DELAY,
                        TRUST)
                .build();
    }

    private FacebookPagesSourceOptions() {}
}
