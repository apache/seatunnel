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
package org.apache.seatunnel.connectors.seatunnel.drift;

import org.apache.seatunnel.api.configuration.Option;
import org.apache.seatunnel.api.configuration.Options;
import org.apache.seatunnel.api.configuration.util.OptionRule;

import java.util.List;

/**
 * Defines Drift authentication, resource selection and request bounds.
 *
 * <p>The standard masked token key carries the API credential.
 */
public final class DriftSourceOptions {
    public static final Option<String> TOKEN =
            text("token", "Drift access token for the Bearer Authorization header.");
    public static final Option<String> CONTACT_EMAIL =
            text("contact_email", "Exact email to look up when selecting contacts.");
    public static final Option<List<String>> RESOURCES =
            Options.key("resources")
                    .listType()
                    .defaultValue(DriftResource.names())
                    .withDescription("Nonempty ordered list of native Drift resources.");
    public static final Option<Integer> ACCOUNT_PAGE_SIZE =
            number("account_page_size", 10, "Account list page size from 1 to 65.");
    public static final Option<Integer> CONVERSATION_PAGE_SIZE =
            number("conversation_page_size", 25, "Conversation list page size from 1 to 100.");
    public static final Option<Integer> MAX_PAGES =
            number(
                    "max_pages_per_resource",
                    10000,
                    "Maximum pages per resource or message parent.");
    public static final Option<Integer> MAX_MESSAGE_CONVERSATIONS =
            number("max_message_conversations", 100000, "Maximum message parents per scan.");
    public static final Option<Integer> MAX_ROWS =
            number("max_rows_per_response", 20000, "Maximum records in a single response.");
    public static final Option<Integer> MIN_INTERVAL =
            number(
                    "min_request_interval_ms",
                    100,
                    "Minimum interval between HTTPS request starts.");
    public static final Option<Integer> MAX_BYTES =
            number("max_response_bytes", 16777216, "Maximum wire and decoded bytes per response.");
    public static final Option<Integer> CONNECT_TIMEOUT =
            number("connect_timeout_ms", 10000, "TCP connection timeout.");
    public static final Option<Integer> REQUEST_TIMEOUT =
            number("request_timeout_ms", 30000, "Deadline for one request attempt.");
    public static final Option<Integer> OPERATION_TIMEOUT =
            number("operation_timeout_ms", 120000, "Deadline for one read including retries.");
    public static final Option<Integer> RETRIES =
            number("max_retries", 3, "Additional attempts for retryable reads.");
    public static final Option<Integer> RETRY_DELAY =
            number("max_retry_delay_ms", 60000, "Maximum accepted retry delay.");
    public static final Option<String> TRUST =
            text(
                    "tls_trust_certificate",
                    "Optional source-local PEM or base64 DER X.509 trust anchor.");

    private DriftSourceOptions() {}

    static OptionRule rule() {
        return OptionRule.builder()
                .required(TOKEN)
                .optional(
                        CONTACT_EMAIL,
                        RESOURCES,
                        ACCOUNT_PAGE_SIZE,
                        CONVERSATION_PAGE_SIZE,
                        MAX_PAGES,
                        MAX_MESSAGE_CONVERSATIONS,
                        MAX_ROWS,
                        MIN_INTERVAL,
                        MAX_BYTES,
                        CONNECT_TIMEOUT,
                        REQUEST_TIMEOUT,
                        OPERATION_TIMEOUT,
                        RETRIES,
                        RETRY_DELAY,
                        TRUST)
                .build();
    }

    private static Option<String> text(String key, String description) {
        return Options.key(key).stringType().noDefaultValue().withDescription(description);
    }

    private static Option<Integer> number(String key, int defaultValue, String description) {
        return Options.key(key).intType().defaultValue(defaultValue).withDescription(description);
    }
}
