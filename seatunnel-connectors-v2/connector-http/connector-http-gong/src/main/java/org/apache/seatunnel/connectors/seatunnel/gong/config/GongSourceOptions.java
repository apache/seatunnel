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

package org.apache.seatunnel.connectors.seatunnel.gong.config;

import org.apache.seatunnel.api.configuration.Option;
import org.apache.seatunnel.api.configuration.Options;
import org.apache.seatunnel.connectors.seatunnel.http.config.HttpCommonOptions;

/** Config options specific to the Gong source, on top of the shared HTTP options. */
public class GongSourceOptions extends HttpCommonOptions {
    public static final Option<String> ACCESS_KEY =
            Options.key("access_key")
                    .stringType()
                    .noDefaultValue()
                    .withDescription("Gong access key");

    public static final Option<String> ACCESS_KEY_SECRET =
            Options.key("access_key_secret")
                    .stringType()
                    .noDefaultValue()
                    .withDescription("Gong access key secret");

    public static final Option<String> FROM_DATE_TIME =
            Options.key("from_date_time")
                    .stringType()
                    .noDefaultValue()
                    .withDescription(
                            "Inclusive start of window [from_date_time, to_date_time), ISO-8601");

    public static final Option<String> TO_DATE_TIME =
            Options.key("to_date_time")
                    .stringType()
                    .noDefaultValue()
                    .withDescription(
                            "Exclusive end of window [from_date_time, to_date_time), ISO-8601");

    public static final Option<String> WORKSPACE_ID =
            Options.key("workspace_id")
                    .stringType()
                    .noDefaultValue()
                    .withDescription("Optional Gong workspace id filter");

    public static final Option<String> BASE_URL =
            Options.key("base_url")
                    .stringType()
                    .noDefaultValue()
                    .withDescription(
                            "Required company-specific HTTPS Gong API base URL; no default");
}
