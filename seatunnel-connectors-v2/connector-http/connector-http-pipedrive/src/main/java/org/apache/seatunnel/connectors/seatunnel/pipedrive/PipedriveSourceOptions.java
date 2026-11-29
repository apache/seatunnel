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

package org.apache.seatunnel.connectors.seatunnel.pipedrive;

import org.apache.seatunnel.api.configuration.Option;
import org.apache.seatunnel.api.configuration.Options;

public final class PipedriveSourceOptions {
    public static final Option<String> TOKEN =
            Options.key("token")
                    .stringType()
                    .noDefaultValue()
                    .withDescription("Pipedrive API token sent in the x-api-token header.");
    public static final Option<String> BASE_URL =
            Options.key("base_url")
                    .stringType()
                    .noDefaultValue()
                    .withDescription(
                            "Trusted company API root, for example https://company.pipedrive.com/api/v2.");
    public static final Option<Boolean> ALLOW_INSECURE_HTTP =
            Options.key("allow_insecure_http")
                    .booleanType()
                    .defaultValue(false)
                    .withDescription(
                            "Allow HTTP for isolated test servers with dummy credentials only.");
    public static final Option<Integer> PAGE_SIZE =
            Options.key("page_size")
                    .intType()
                    .defaultValue(100)
                    .withDescription("Deals per request, from 1 to 500.");
    public static final Option<String> UPDATED_SINCE =
            Options.key("updated_since")
                    .stringType()
                    .noDefaultValue()
                    .withDescription(
                            "Inclusive update_time lower bound in RFC3339 format with an explicit offset.");
    public static final Option<String> UPDATED_UNTIL =
            Options.key("updated_until")
                    .stringType()
                    .noDefaultValue()
                    .withDescription(
                            "Exclusive update_time upper bound in RFC3339 format with an explicit offset.");
    public static final Option<Integer> RETRY =
            Options.key("retry")
                    .intType()
                    .defaultValue(3)
                    .withDescription(
                            "Additional attempts per page for HTTP 429 and 5xx, from 0 to 10. Transport and parse failures are not retried.");
    public static final Option<Integer> RETRY_BACKOFF_MS =
            Options.key("retry_backoff_ms")
                    .intType()
                    .defaultValue(1000)
                    .withDescription(
                            "Initial exponential retry delay in milliseconds, from 1 to 60000, capped at 60000. Retry-After takes precedence.");
    public static final Option<Integer> REQUEST_TIMEOUT_MS =
            Options.key("request_timeout_ms")
                    .intType()
                    .defaultValue(30000)
                    .withDescription(
                            "Connection, pool and socket timeout in milliseconds, from 1 to 300000.");

    private PipedriveSourceOptions() {}
}
