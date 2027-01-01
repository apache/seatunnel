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
package org.apache.seatunnel.connectors.seatunnel.deepset;

import org.apache.seatunnel.api.configuration.Option;
import org.apache.seatunnel.api.configuration.Options;
import org.apache.seatunnel.api.configuration.util.OptionRule;

/** Declares the Deepset sink options used by the factory and configuration parser. */
final class DeepsetSinkOptions {
    static final String EU = "https://api.cloud.deepset.ai";
    static final String US = "https://api.us.deepset.ai";

    static final Option<String> TOKEN =
            Options.key("token")
                    .stringType()
                    .noDefaultValue()
                    .withDescription("Haystack Enterprise Platform API key.");
    static final Option<String> WORKSPACE =
            Options.key("workspace")
                    .stringType()
                    .noDefaultValue()
                    .withDescription("Exact name of the destination workspace.");
    static final Option<String> NAMESPACE =
            Options.key("file_namespace")
                    .stringType()
                    .noDefaultValue()
                    .withDescription("Stable namespace for the logical input document collection.");
    static final Option<String> ENDPOINT =
            Options.key("endpoint")
                    .stringType()
                    .defaultValue(EU)
                    .withDescription(
                            "EU, US or privately hosted Deepset HTTPS origin without a path.");
    static final Option<String> TRUST =
            Options.key("trust_certificate")
                    .stringType()
                    .noDefaultValue()
                    .withDescription(
                            "Worker-local X.509 PEM trust file for a custom HTTPS origin.");
    static final Option<String> KEY_FIELD =
            Options.key("document_key_field")
                    .stringType()
                    .defaultValue("document_key")
                    .withDescription("STRING input column containing a stable document key.");
    static final Option<String> CONTENT_FIELD =
            Options.key("content_field")
                    .stringType()
                    .defaultValue("content")
                    .withDescription(
                            "STRING input column containing the extracted Markdown document.");
    static final Option<DeepsetMode> MODE =
            Options.key("write_mode")
                    .enumType(DeepsetMode.class)
                    .defaultValue(DeepsetMode.APPEND_DEDUP)
                    .withDescription(
                            "Same-name handling: APPEND, APPEND_DEDUP, KEEP or OVERWRITE.");
    static final Option<Integer> DOCUMENT_BYTES =
            Options.key("max_document_bytes")
                    .intType()
                    .defaultValue(16777216)
                    .withDescription("Maximum UTF-8 bytes in one Markdown file.");
    static final Option<Integer> METADATA_BYTES =
            Options.key("max_metadata_bytes")
                    .intType()
                    .defaultValue(32766)
                    .withDescription("Maximum UTF-8 bytes in one metadata object.");
    static final Option<Integer> RESPONSE_BYTES =
            Options.key("max_response_bytes")
                    .intType()
                    .defaultValue(1048576)
                    .withDescription("Maximum decoded bytes in one provider response.");
    static final Option<Integer> TIMEOUT =
            Options.key("request_timeout_ms")
                    .intType()
                    .defaultValue(30000)
                    .withDescription("Deadline per HTTP operation including safe read retries.");
    static final Option<Integer> ATTEMPTS =
            Options.key("max_read_attempts")
                    .intType()
                    .defaultValue(4)
                    .withDescription(
                            "Maximum attempts for a read-only API operation, including the first.");

    private DeepsetSinkOptions() {}

    static OptionRule rules() {
        return OptionRule.builder()
                .required(TOKEN, WORKSPACE, NAMESPACE)
                .optional(
                        ENDPOINT,
                        TRUST,
                        KEY_FIELD,
                        CONTENT_FIELD,
                        MODE,
                        DOCUMENT_BYTES,
                        METADATA_BYTES,
                        RESPONSE_BYTES,
                        TIMEOUT,
                        ATTEMPTS)
                .build();
    }
}
