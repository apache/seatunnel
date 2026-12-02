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

package org.apache.seatunnel.connectors.seatunnel.chroma;

import org.apache.seatunnel.api.configuration.Option;
import org.apache.seatunnel.api.configuration.Options;

import java.util.Collections;
import java.util.List;
import java.util.Map;

final class ChromaSinkOptions {
    static final Option<String> ENDPOINT =
            required("endpoint", "HTTP or HTTPS Chroma server origin.");
    static final Option<String> TOKEN = setting("token", "", "Chroma Cloud API token.");
    static final Option<String> USERNAME =
            setting("username", "", "Basic user for a compatible self-hosted Chroma server.");
    static final Option<String> PASSWORD =
            setting("password", "", "Basic password for a compatible self-hosted Chroma server.");
    static final Option<String> TENANT =
            setting("tenant", "default_tenant", "Chroma tenant identifier.");
    static final Option<String> DATABASE =
            setting("database", "default_database", "Chroma database name.");
    static final Option<String> COLLECTION = required("collection", "Chroma vector collection.");
    static final Option<String> TLS_TRUST_CERTIFICATE =
            setting(
                    "tls_trust_certificate",
                    "",
                    "Absolute engine-local PEM or DER TLS trust anchor.");
    static final Option<Integer> BATCH_SIZE =
            integer("batch_size", 128, "Maximum records in one vector request.");
    static final Option<String> MODE =
            setting("mode", "append", "Write mode for the selected scope.");
    static final Option<String> NAMESPACE =
            setting("namespace", "", "Namespace for the document scope.");
    static final Option<String> STREAM = setting("stream", "", "Stream for the document scope.");
    static final Option<String> NAMESPACE_FIELD =
            setting("namespace_field", "", "Row path for a namespace.");
    static final Option<String> STREAM_FIELD =
            setting("stream_field", "", "Row path for a stream.");
    static final Option<List<String>> PRIMARY_KEYS =
            list("primary_keys", "Ordered field paths for record identity.");
    static final Option<List<String>> TEXT_FIELDS =
            list("text_fields", "Row paths included in embedding text.");
    static final Option<List<String>> METADATA_FIELDS =
            list("metadata_fields", "Row paths included as metadata.");
    static final Option<Map<String, String>> FIELD_NAME_MAPPINGS =
            Options.key("field_name_mappings")
                    .mapType()
                    .defaultValue(Collections.emptyMap())
                    .withDescription("Renames selected text and metadata fields.");
    static final Option<Boolean> OMIT_RAW_TEXT =
            Options.key("omit_raw_text")
                    .booleanType()
                    .defaultValue(false)
                    .withDescription("Omit generated chunk text from stored documents.");
    static final Option<String> SPLITTER =
            setting("splitter", "separator", "Text splitting strategy.");
    static final Option<List<String>> SEPARATORS =
            Options.key("separators")
                    .listType()
                    .defaultValue(List.of("\n\n", "\n", " ", ""))
                    .withDescription("Ordered literal splitter separators.");
    static final Option<Boolean> KEEP_SEPARATOR =
            Options.key("keep_separator")
                    .booleanType()
                    .defaultValue(false)
                    .withDescription(
                            "Keep the literal separator at the start of the next section.");
    static final Option<Integer> MARKDOWN_LEVEL =
            integer("markdown_level", 1, "Maximum split heading level.");
    static final Option<String> CODE_LANGUAGE =
            setting("code_language", "", "Language for code splitting.");
    static final Option<Integer> CHUNK_SIZE =
            integer("chunk_size", 400, "Maximum GPT-2 tokens per chunk.");
    static final Option<Integer> CHUNK_OVERLAP =
            integer("chunk_overlap", 0, "Maximum GPT-2 tokens of repeated context.");
    static final Option<String> TOKENIZER_DATA_FILE =
            setting("tokenizer_data_file", "", "Optional verified GPT-2 rank file.");
    static final Option<String> EMBEDDING_MODE =
            required("embedding_mode", "Embedding provider or local mode.");
    static final Option<String> EMBEDDING_TOKEN =
            setting("embedding_secret_key", "", "Credential for the embedding service.");
    static final Option<String> EMBEDDING_URL =
            setting(
                    "embedding_url",
                    "",
                    "API base for remote embeddings. Credentialed requests require HTTPS.");
    static final Option<String> EMBEDDING_MODEL =
            setting("embedding_model", ChromaConfig.ADA, "Model for OpenAI-compatible service.");
    static final Option<String> EMBEDDING_DEPLOYMENT =
            setting("embedding_deployment", "", "Azure model deployment name.");
    static final Option<String> EMBEDDING_FIELD =
            setting("embedding_field", "", "Row path holding an existing vector.");
    static final Option<Integer> EMBEDDING_DIMENSIONS =
            integer(
                    "embedding_dimensions",
                    0,
                    "Dimensions for existing or compatible embedding vectors.");
    static final Option<Integer> MAX_ROW_BYTES =
            integer("max_row_bytes", 262144, "Maximum serialized input bytes.");
    static final Option<Integer> MAX_BUFFER_BYTES =
            integer("max_buffer_bytes", 4194304, "Estimated pending document budget in bytes.");
    static final Option<Integer> MAX_BODY_BYTES =
            integer("max_body_bytes", 4194304, "Maximum JSON request or response bytes.");
    static final Option<Integer> MAX_CHUNKS_PER_ROW =
            integer("max_chunks_per_row", 100, "Maximum chunks per input row.");
    static final Option<Integer> CONNECT_TIMEOUT =
            integer("connect_timeout_ms", 10000, "HTTP connection timeout.");
    static final Option<Integer> READ_TIMEOUT =
            integer("read_timeout_ms", 15000, "HTTP read inactivity timeout.");
    static final Option<Integer> REQUEST_TIMEOUT =
            integer("request_timeout_ms", 30000, "Absolute operation timeout including retries.");
    static final Option<Integer> FLUSH_TIMEOUT =
            integer("flush_timeout_ms", 120000, "Total HTTP time for one buffered flush.");
    static final Option<Integer> MAX_ATTEMPTS =
            integer("max_attempts", 3, "Maximum attempts for eligible retries.");

    private ChromaSinkOptions() {}

    private static Option<String> required(String name, String description) {
        return Options.key(name).stringType().noDefaultValue().withDescription(description);
    }

    private static Option<String> setting(String name, String defaultValue, String description) {
        return Options.key(name)
                .stringType()
                .defaultValue(defaultValue)
                .withDescription(description);
    }

    private static Option<Integer> integer(String name, int defaultValue, String description) {
        return Options.key(name).intType().defaultValue(defaultValue).withDescription(description);
    }

    private static Option<List<String>> list(String name, String description) {
        return Options.key(name)
                .listType()
                .defaultValue(Collections.emptyList())
                .withDescription(description);
    }
}
