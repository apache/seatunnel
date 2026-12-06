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

package org.apache.seatunnel.connectors.seatunnel.openai;

import org.apache.seatunnel.api.configuration.Option;
import org.apache.seatunnel.api.configuration.Options;

import java.util.Arrays;
import java.util.Collections;
import java.util.List;

public final class OpenAISourceOptions {
    private OpenAISourceOptions() {}

    public static final Option<String> API_KEY =
            Options.key("api_key")
                    .stringType()
                    .noDefaultValue()
                    .withDescription(
                            "OpenAI API key, sent only as the Authorization: Bearer request header. Treat it as secret material; see the credential safety notes in the guide.");
    public static final Option<String> RESOURCE =
            Options.key("resource")
                    .stringType()
                    .noDefaultValue()
                    .withDescription(
                            "Which OpenAI list to read: files, vector_stores or batches. One resource per source instance.");
    public static final Option<String> PURPOSE =
            Options.key("purpose")
                    .stringType()
                    .noDefaultValue()
                    .withDescription(
                            "Optional filter for resource = files only: only return files with the given purpose (assistants, batch, fine-tune, vision, user_data, ...). Rejected for the other resources.");
    public static final Option<Integer> PAGE_SIZE =
            Options.key("page_size")
                    .intType()
                    .defaultValue(100)
                    .withDescription(
                            "limit list parameter, clamped to 1..100 (the endpoint maximum for vector_stores and batches; files accepts higher values but the reader keeps one bound).");
    public static final Option<String> ORDER =
            Options.key("order")
                    .stringType()
                    .defaultValue("desc")
                    .withDescription(
                            "Sort order by created_at: desc (the API default, newest first - a snapshot tail read) or asc (a full export read).");
    public static final Option<Integer> MAX_RECORDS =
            Options.key("max_records")
                    .intType()
                    .noDefaultValue()
                    .withDescription(
                            "Fail, never truncate, once more records than this bound would be read across the whole walk; unlimited when omitted.");
    public static final Option<Integer> TIMEOUT =
            Options.key("request_timeout_ms")
                    .intType()
                    .defaultValue(10000)
                    .withDescription("Per-request HTTP timeout, 100 to 120000 ms.");
    public static final Option<Integer> RETRIES =
            Options.key("retry_attempts")
                    .intType()
                    .defaultValue(3)
                    .withDescription(
                            "Additional attempts per request for 429, 5xx or transport failure, 0 to 10; a Retry-After header is honored and capped at 60 s.");
    public static final Option<String> BASE_URL =
            Options.key("base_url")
                    .stringType()
                    .defaultValue("https://api.openai.com/v1")
                    .withDescription(
                            "HTTPS API origin ending with the version path, with no query, fragment or userinfo; override for gateways.");
    public static final Option<Boolean> ALLOW_INSECURE_URL =
            Options.key("allow_insecure_url")
                    .booleanType()
                    .defaultValue(false)
                    .withDescription(
                            "Test-only switch to permit a non-https base_url (a mock origin). Off by default so the api_key is never sent in plaintext.");

    static final List<String> RESOURCE_NAMES =
            Collections.unmodifiableList(Arrays.asList("files", "vector_stores", "batches"));
    static final List<String> ORDERS = Collections.unmodifiableList(Arrays.asList("asc", "desc"));

    @SuppressWarnings("serial")
    static final class MissingKeyException extends IllegalArgumentException {
        MissingKeyException(String message) {
            super(message);
        }
    }
}
