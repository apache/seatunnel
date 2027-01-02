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
package org.apache.seatunnel.connectors.seatunnel.ebayfulfillment;

import org.apache.seatunnel.api.configuration.Option;
import org.apache.seatunnel.api.configuration.Options;
import org.apache.seatunnel.api.configuration.util.OptionRule;

/**
 * Defines seller-order read scope, credential lifecycle and bounded transport settings.
 *
 * <p>The selected native order endpoint is read-only and requires seller user consent.
 */
final class EbayFulfillmentSourceOptions {
    static final Option<String> CLIENT_ID =
            Options.key("client_id")
                    .stringType()
                    .noDefaultValue()
                    .withDescription("Developer application client identifier.");

    static final Option<String> CLIENT_SECRET =
            Options.key("client_secret")
                    .stringType()
                    .noDefaultValue()
                    .withDescription("Developer application client secret.");

    static final Option<String> REFRESH_TOKEN =
            Options.key("refresh_token")
                    .stringType()
                    .noDefaultValue()
                    .withDescription(
                            "Seller user refresh token with the sell.fulfillment or sell.fulfillment.readonly consent scope.");

    static final Option<String> ENVIRONMENT =
            Options.key("environment")
                    .stringType()
                    .defaultValue("production")
                    .withDescription("API environment: production or sandbox.");

    static final Option<String> START_DATE =
            Options.key("start_date")
                    .stringType()
                    .noDefaultValue()
                    .withDescription(
                            "Inclusive timestamp with an offset and at most millisecond precision.");

    static final Option<String> END_DATE =
            Options.key("end_date")
                    .stringType()
                    .noDefaultValue()
                    .withDescription(
                            "Exclusive timestamp; omitted upper bound freezes once at scan creation.");

    static final Option<Integer> PAGE_SIZE =
            Options.key("page_size")
                    .intType()
                    .defaultValue(200)
                    .withDescription("Requested native page size, from 1 to 200.");

    static final Option<Integer> MAX_PAGES =
            Options.key("max_pages")
                    .intType()
                    .defaultValue(10000)
                    .withDescription("Maximum logical order pages, from 1 to 100000.");

    static final Option<Integer> MAX_BYTES =
            Options.key("max_response_bytes")
                    .intType()
                    .defaultValue(16777216)
                    .withDescription(
                            "Independent wire and decoded bytes per response, from 1024 to 67108864.");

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
                            "Deadline per HTTPS attempt, from 100 to 300000 milliseconds.");

    static final Option<Integer> OPERATION_TIMEOUT =
            Options.key("operation_timeout_ms")
                    .intType()
                    .defaultValue(120000)
                    .withDescription(
                            "Whole-page deadline including token requests and retries, up to 600000 milliseconds.");

    static final Option<Integer> RETRIES =
            Options.key("max_retries")
                    .intType()
                    .defaultValue(3)
                    .withDescription("Additional eligible attempts per request, from 0 to 8.");

    static final Option<Integer> RETRY_DELAY =
            Options.key("max_retry_delay_ms")
                    .intType()
                    .defaultValue(60000)
                    .withDescription(
                            "Largest allowed retry delay, from 250 to 600000 milliseconds.");

    static final Option<String> TRUST =
            Options.key("tls_trust_certificate")
                    .stringType()
                    .noDefaultValue()
                    .withDescription(
                            "Optional inline single X.509 PEM or Base64 DER trust anchor.");

    static OptionRule rule() {
        return OptionRule.builder()
                .required(CLIENT_ID, CLIENT_SECRET, REFRESH_TOKEN, START_DATE)
                .optional(
                        ENVIRONMENT,
                        END_DATE,
                        PAGE_SIZE,
                        MAX_PAGES,
                        MAX_BYTES,
                        CONNECT_TIMEOUT,
                        REQUEST_TIMEOUT,
                        OPERATION_TIMEOUT,
                        RETRIES,
                        RETRY_DELAY,
                        TRUST)
                .build();
    }

    private EbayFulfillmentSourceOptions() {}
}
