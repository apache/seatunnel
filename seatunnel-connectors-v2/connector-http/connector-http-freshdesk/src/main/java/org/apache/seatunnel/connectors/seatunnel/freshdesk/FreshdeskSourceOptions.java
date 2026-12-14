/*
 * Licensed to the Apache Software Foundation (ASF) under one or more
 * contributor license agreements.  See the NOTICE file distributed with
 * this work for additional information regarding copyright ownership.
 * The ASF licenses this file to You under the Apache License, Version 2.0
 * (the "License"); you may not use this file except in compliance with
 * the License.  You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package org.apache.seatunnel.connectors.seatunnel.freshdesk;

import org.apache.seatunnel.api.configuration.Option;
import org.apache.seatunnel.api.configuration.Options;

final class FreshdeskSourceOptions {
    static final Option<String> BASE_URL =
            Options.key("base_url")
                    .stringType()
                    .noDefaultValue()
                    .withDescription(
                            "Trusted Freshdesk account origin, for example https://example.freshdesk.com.");
    static final Option<String> API_KEY =
            Options.key("token")
                    .stringType()
                    .noDefaultValue()
                    .withDescription("Freshdesk API key.");
    static final Option<String> UPDATED_SINCE =
            Options.key("updated_since")
                    .stringType()
                    .noDefaultValue()
                    .withDescription(
                            "ISO-8601 timestamp specifying the earliest ticket update to read.");
    static final Option<Boolean> ALLOW_INSECURE_HTTP =
            Options.key("allow_insecure_http")
                    .booleanType()
                    .defaultValue(false)
                    .withDescription(
                            "Permit HTTP only for a local fixture with dummy credentials.");
    static final Option<Integer> PAGE_SIZE =
            Options.key("page_size")
                    .intType()
                    .defaultValue(100)
                    .withDescription("Tickets per page, from 1 to 100.");
    static final Option<Integer> RETRY =
            Options.key("retry")
                    .intType()
                    .defaultValue(3)
                    .withDescription("Maximum retries per page on HTTP 429 and 5xx, from 0 to 10.");
    static final Option<Integer> RETRY_BACKOFF_MS =
            Options.key("retry_backoff_ms")
                    .intType()
                    .defaultValue(1000)
                    .withDescription("Initial retry delay in milliseconds, from 1 to 60000.");
    static final Option<Integer> REQUEST_TIMEOUT_MS =
            Options.key("request_timeout_ms")
                    .intType()
                    .defaultValue(30000)
                    .withDescription(
                            "HTTP connection and socket timeout, from 1 to 300000 milliseconds.");

    private FreshdeskSourceOptions() {}
}
