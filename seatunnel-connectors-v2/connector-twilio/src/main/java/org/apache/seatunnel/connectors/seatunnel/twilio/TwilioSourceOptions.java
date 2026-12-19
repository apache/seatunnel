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

package org.apache.seatunnel.connectors.seatunnel.twilio;

import org.apache.seatunnel.api.configuration.Option;
import org.apache.seatunnel.api.configuration.Options;

import java.util.Arrays;
import java.util.Collections;
import java.util.List;

public final class TwilioSourceOptions {
    private TwilioSourceOptions() {}

    public static final Option<String> ACCOUNT_SID =
            Options.key("account_sid")
                    .stringType()
                    .noDefaultValue()
                    .withDescription(
                            "Twilio Account SID, 34 characters starting with AC, used as the HTTP Basic user name.");
    public static final Option<String> AUTH_TOKEN =
            Options.key("auth_token")
                    .stringType()
                    .noDefaultValue()
                    .withDescription(
                            "Twilio auth token, used as the HTTP Basic password. Treat it as secret material; prefer config shading or the encrypt-config endpoint.");
    public static final Option<String> RESOURCE =
            Options.key("resource")
                    .stringType()
                    .noDefaultValue()
                    .withDescription(
                            "Which list resource to read: messages or calls. One resource per source instance; declare a second Twilio source block for the other.");
    public static final Option<String> START_DATE =
            Options.key("start_date")
                    .stringType()
                    .noDefaultValue()
                    .withDescription(
                            "Inclusive lower bound, ISO 8601 in UTC: yyyy-MM-dd or yyyy-MM-ddTHH:mm:ssZ (an explicit offset is accepted, a time without an offset is rejected). Mapped to DateSent>= for messages and StartTime>= for calls.");
    public static final Option<String> END_DATE =
            Options.key("end_date")
                    .stringType()
                    .noDefaultValue()
                    .withDescription(
                            "Inclusive upper bound in the same format. When omitted, the reader's initialization time in UTC is used, computed once per run.");
    public static final Option<Integer> PAGE_SIZE =
            Options.key("page_size")
                    .intType()
                    .defaultValue(1000)
                    .withDescription(
                            "PageSize list parameter, 1 to 1000 (the API maximum; the API default is 50).");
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
                    .defaultValue("https://api.twilio.com")
                    .withDescription(
                            "HTTPS API origin without a path, query, fragment or userinfo;"
                                    + " override for regional deployments.");
    public static final Option<Boolean> ALLOW_INSECURE_URL =
            Options.key("allow_insecure_url")
                    .booleanType()
                    .defaultValue(false)
                    .withDescription(
                            "Test-only switch to permit a non-https base_url (a mock origin)."
                                    + " Off by default so the account credentials are never sent"
                                    + " in plaintext.");

    static final List<String> RESOURCE_NAMES =
            Collections.unmodifiableList(Arrays.asList("messages", "calls"));
}
