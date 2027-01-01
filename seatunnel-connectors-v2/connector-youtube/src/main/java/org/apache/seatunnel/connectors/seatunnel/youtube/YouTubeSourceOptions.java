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

package org.apache.seatunnel.connectors.seatunnel.youtube;

import org.apache.seatunnel.api.configuration.Option;
import org.apache.seatunnel.api.configuration.Options;

import java.util.Arrays;
import java.util.Collections;
import java.util.List;

public final class YouTubeSourceOptions {
    private YouTubeSourceOptions() {}

    public static final Option<String> API_KEY =
            Options.key("api_key")
                    .stringType()
                    .noDefaultValue()
                    .withDescription(
                            "Google API key, sent as the key query parameter. Reads filtered by channel_id or playlist_id do not require OAuth. Treat it as secret material; prefer config shading or the encrypt-config endpoint.");
    public static final Option<String> RESOURCE =
            Options.key("resource")
                    .stringType()
                    .noDefaultValue()
                    .withDescription(
                            "Which public list to read: activities (a channel's activity feed inside a time window) or playlist_items (one playlist's current items). One resource per source instance.");
    public static final Option<String> CHANNEL_ID =
            Options.key("channel_id")
                    .stringType()
                    .noDefaultValue()
                    .withDescription(
                            "Required for resource = activities; rejected for playlist_items. The channel whose activity events are read.");
    public static final Option<String> PLAYLIST_ID =
            Options.key("playlist_id")
                    .stringType()
                    .noDefaultValue()
                    .withDescription(
                            "Required for resource = playlist_items; rejected for activities. Public or unlisted playlists only; private playlists need OAuth which is not supported.");
    public static final Option<String> START_DATE =
            Options.key("start_date")
                    .stringType()
                    .noDefaultValue()
                    .withDescription(
                            "Inclusive lower bound, ISO 8601 in UTC: yyyy-MM-dd or yyyy-MM-ddTHH:mm:ssZ (an explicit offset is accepted, a time without an offset is rejected). Mapped to publishedAfter for activities; rejected for playlist_items because that endpoint has no server-side time filter.");
    public static final Option<String> END_DATE =
            Options.key("end_date")
                    .stringType()
                    .noDefaultValue()
                    .withDescription(
                            "Inclusive upper bound in the same format, mapped to publishedBefore for activities. When omitted, the reader's initialization time in UTC is used, computed once per run. Rejected for playlist_items.");
    public static final Option<Integer> PAGE_SIZE =
            Options.key("page_size")
                    .intType()
                    .defaultValue(50)
                    .withDescription(
                            "maxResults list parameter. Clamped to 1..50 (50 is the API maximum; both endpoints cost 1 quota unit per call).");
    public static final Option<Integer> MAX_RECORDS =
            Options.key("max_records")
                    .intType()
                    .noDefaultValue()
                    .withDescription(
                            "Fail, never truncate, once more records than this bound were read across all pages; unlimited when omitted.");
    public static final Option<Integer> TIMEOUT =
            Options.key("request_timeout_ms")
                    .intType()
                    .defaultValue(10000)
                    .withDescription(
                            "One deadline for the whole request exchange - connect, headers and"
                                    + " body - 100 to 120000 ms; a drip-feed response fails at"
                                    + " the deadline even when each single read stays under the"
                                    + " socket timeout.");
    public static final Option<Integer> RETRIES =
            Options.key("retry_attempts")
                    .intType()
                    .defaultValue(3)
                    .withDescription(
                            "Additional attempts per request for 429, 5xx or transport failure, 0 to 10; a Retry-After header is honored and capped at 60 s.");
    public static final Option<String> BASE_URL =
            Options.key("base_url")
                    .stringType()
                    .defaultValue("https://youtube.googleapis.com")
                    .withDescription(
                            "HTTPS API origin without a path, query, fragment or userinfo.");
    public static final Option<Boolean> ALLOW_INSECURE_URL =
            Options.key("allow_insecure_url")
                    .booleanType()
                    .defaultValue(false)
                    .withDescription(
                            "Test-only switch to permit a non-https base_url (a mock origin)."
                                    + " Off by default so the api_key is never sent in"
                                    + " plaintext.");

    static final List<String> RESOURCE_NAMES =
            Collections.unmodifiableList(Arrays.asList("activities", "playlist_items"));
}
