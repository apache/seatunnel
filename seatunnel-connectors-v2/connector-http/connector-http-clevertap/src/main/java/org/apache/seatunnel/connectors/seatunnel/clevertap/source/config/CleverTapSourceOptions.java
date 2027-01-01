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

package org.apache.seatunnel.connectors.seatunnel.clevertap.source.config;

import org.apache.seatunnel.api.configuration.Option;
import org.apache.seatunnel.api.configuration.Options;

public final class CleverTapSourceOptions {

    private CleverTapSourceOptions() {}

    public static final Option<String> ACCOUNT_ID =
            Options.key("account_id")
                    .stringType()
                    .noDefaultValue()
                    .withDescription("CleverTap account ID (X-CleverTap-Account-Id)");

    public static final Option<String> PASSCODE =
            Options.key("passcode")
                    .stringType()
                    .noDefaultValue()
                    .withDescription("CleverTap account passcode (X-CleverTap-Passcode)");

    public static final Option<String> REGION =
            Options.key("region")
                    .stringType()
                    .noDefaultValue()
                    .withDescription(
                            "CleverTap data-center region key such as in1, sg1, us1, aps3 or mec1."
                                    + " Leave unset for the default Europe endpoint (api.clevertap.com)");

    public static final Option<String> BASE_URL =
            Options.key("base_url")
                    .stringType()
                    .noDefaultValue()
                    .withDescription(
                            "Full API base URL. Overrides region, for example for a proxy");

    public static final Option<String> EVENT_NAME =
            Options.key("event_name")
                    .stringType()
                    .noDefaultValue()
                    .withDescription("Name of the single event to export");

    public static final Option<Integer> FROM_DATE =
            Options.key("from_date")
                    .intType()
                    .noDefaultValue()
                    .withDescription("Start date, inclusive, in YYYYMMDD format");

    public static final Option<Integer> TO_DATE =
            Options.key("to_date")
                    .intType()
                    .noDefaultValue()
                    .withDescription(
                            "End date, inclusive, in YYYYMMDD format. Required in batch mode;"
                                    + " in streaming mode it defaults to today");

    public static final Option<String> TIMEZONE =
            Options.key("timezone")
                    .stringType()
                    .defaultValue("UTC")
                    .withDescription(
                            "Time zone used to work out today's date when to_date is not set"
                                    + " (streaming mode). Use the time zone of your CleverTap account");

    public static final Option<Integer> LOOKBACK_SECONDS =
            Options.key("lookback_seconds")
                    .intType()
                    .defaultValue(0)
                    .withDescription(
                            "Streaming mode: also look at records up to this many seconds older than"
                                    + " the newest one already read, to pick up late-arriving events");

    public static final Option<Integer> BATCH_SIZE =
            Options.key("batch_size")
                    .intType()
                    .defaultValue(500)
                    .withDescription("Records per page, between 1 and 5000");
}
