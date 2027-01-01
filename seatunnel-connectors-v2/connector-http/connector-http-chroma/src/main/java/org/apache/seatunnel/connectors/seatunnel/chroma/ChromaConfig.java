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
import org.apache.seatunnel.api.configuration.ReadonlyConfig;
import org.apache.seatunnel.api.table.catalog.TablePath;

import java.io.Serializable;
import java.net.URI;
import java.nio.charset.StandardCharsets;
import java.nio.file.InvalidPathException;
import java.nio.file.Path;
import java.util.Arrays;
import java.util.Base64;
import java.util.Collections;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.TreeMap;
import java.util.function.Function;
import java.util.regex.Pattern;

import static org.apache.seatunnel.connectors.seatunnel.chroma.ChromaSinkOptions.BATCH_SIZE;
import static org.apache.seatunnel.connectors.seatunnel.chroma.ChromaSinkOptions.CHUNK_OVERLAP;
import static org.apache.seatunnel.connectors.seatunnel.chroma.ChromaSinkOptions.CHUNK_SIZE;
import static org.apache.seatunnel.connectors.seatunnel.chroma.ChromaSinkOptions.CODE_LANGUAGE;
import static org.apache.seatunnel.connectors.seatunnel.chroma.ChromaSinkOptions.COLLECTION;
import static org.apache.seatunnel.connectors.seatunnel.chroma.ChromaSinkOptions.CONNECT_TIMEOUT;
import static org.apache.seatunnel.connectors.seatunnel.chroma.ChromaSinkOptions.DATABASE;
import static org.apache.seatunnel.connectors.seatunnel.chroma.ChromaSinkOptions.EMBEDDING_DEPLOYMENT;
import static org.apache.seatunnel.connectors.seatunnel.chroma.ChromaSinkOptions.EMBEDDING_DIMENSIONS;
import static org.apache.seatunnel.connectors.seatunnel.chroma.ChromaSinkOptions.EMBEDDING_FIELD;
import static org.apache.seatunnel.connectors.seatunnel.chroma.ChromaSinkOptions.EMBEDDING_MODE;
import static org.apache.seatunnel.connectors.seatunnel.chroma.ChromaSinkOptions.EMBEDDING_MODEL;
import static org.apache.seatunnel.connectors.seatunnel.chroma.ChromaSinkOptions.EMBEDDING_TOKEN;
import static org.apache.seatunnel.connectors.seatunnel.chroma.ChromaSinkOptions.EMBEDDING_URL;
import static org.apache.seatunnel.connectors.seatunnel.chroma.ChromaSinkOptions.ENDPOINT;
import static org.apache.seatunnel.connectors.seatunnel.chroma.ChromaSinkOptions.FIELD_NAME_MAPPINGS;
import static org.apache.seatunnel.connectors.seatunnel.chroma.ChromaSinkOptions.FLUSH_TIMEOUT;
import static org.apache.seatunnel.connectors.seatunnel.chroma.ChromaSinkOptions.KEEP_SEPARATOR;
import static org.apache.seatunnel.connectors.seatunnel.chroma.ChromaSinkOptions.MARKDOWN_LEVEL;
import static org.apache.seatunnel.connectors.seatunnel.chroma.ChromaSinkOptions.MAX_ATTEMPTS;
import static org.apache.seatunnel.connectors.seatunnel.chroma.ChromaSinkOptions.MAX_BODY_BYTES;
import static org.apache.seatunnel.connectors.seatunnel.chroma.ChromaSinkOptions.MAX_BUFFER_BYTES;
import static org.apache.seatunnel.connectors.seatunnel.chroma.ChromaSinkOptions.MAX_CHUNKS_PER_ROW;
import static org.apache.seatunnel.connectors.seatunnel.chroma.ChromaSinkOptions.MAX_ROW_BYTES;
import static org.apache.seatunnel.connectors.seatunnel.chroma.ChromaSinkOptions.METADATA_FIELDS;
import static org.apache.seatunnel.connectors.seatunnel.chroma.ChromaSinkOptions.MODE;
import static org.apache.seatunnel.connectors.seatunnel.chroma.ChromaSinkOptions.NAMESPACE;
import static org.apache.seatunnel.connectors.seatunnel.chroma.ChromaSinkOptions.NAMESPACE_FIELD;
import static org.apache.seatunnel.connectors.seatunnel.chroma.ChromaSinkOptions.OMIT_RAW_TEXT;
import static org.apache.seatunnel.connectors.seatunnel.chroma.ChromaSinkOptions.PASSWORD;
import static org.apache.seatunnel.connectors.seatunnel.chroma.ChromaSinkOptions.PRIMARY_KEYS;
import static org.apache.seatunnel.connectors.seatunnel.chroma.ChromaSinkOptions.READ_TIMEOUT;
import static org.apache.seatunnel.connectors.seatunnel.chroma.ChromaSinkOptions.REQUEST_TIMEOUT;
import static org.apache.seatunnel.connectors.seatunnel.chroma.ChromaSinkOptions.SEPARATORS;
import static org.apache.seatunnel.connectors.seatunnel.chroma.ChromaSinkOptions.SPLITTER;
import static org.apache.seatunnel.connectors.seatunnel.chroma.ChromaSinkOptions.STREAM;
import static org.apache.seatunnel.connectors.seatunnel.chroma.ChromaSinkOptions.STREAM_FIELD;
import static org.apache.seatunnel.connectors.seatunnel.chroma.ChromaSinkOptions.TENANT;
import static org.apache.seatunnel.connectors.seatunnel.chroma.ChromaSinkOptions.TEXT_FIELDS;
import static org.apache.seatunnel.connectors.seatunnel.chroma.ChromaSinkOptions.TLS_TRUST_CERTIFICATE;
import static org.apache.seatunnel.connectors.seatunnel.chroma.ChromaSinkOptions.TOKEN;
import static org.apache.seatunnel.connectors.seatunnel.chroma.ChromaSinkOptions.TOKENIZER_DATA_FILE;
import static org.apache.seatunnel.connectors.seatunnel.chroma.ChromaSinkOptions.USERNAME;

/**
 * Holds settings for one Chroma vector writer and its separate embedding provider.
 *
 * <p>Checkpoint compatibility compares a digest of the destination and transformation parameters.
 */
final class ChromaConfig implements Serializable {
    private static final long serialVersionUID = 1L;
    static final String CLOUD_TOKEN = "x-chroma-token";
    static final String BEARER = "Authorization";
    static final String AZURE_KEY = "api-key";
    private static final Pattern COLLECTION_NAME =
            Pattern.compile("[A-Za-z0-9][A-Za-z0-9_.-]{1,61}[A-Za-z0-9]");
    private static final Pattern TOKEN_HEADER = Pattern.compile("[!-~]{1,4096}");
    private static final Pattern DEPLOYMENT = Pattern.compile("[A-Za-z0-9_.-]{1,128}");
    static final String ADA = "text-embedding-ada-002";

    final URI collectionsUrl;
    final String authHeader;
    final String authorization;
    final String trustCertificate;
    final int batchSize;
    final Mode mode;
    final String namespace;
    final String stream;
    final String namespaceField;
    final String streamField;
    final List<String> primaryKeys;
    final List<String> textFields;
    final List<String> metadataFields;
    final Map<String, String> rename;
    final boolean omitText;
    final Splitter splitter;
    final List<String> separators;
    final boolean keepSeparator;
    final int markdownLevel;
    final String codeLanguage;
    final int chunkSize;
    final int overlap;
    final String tokenizerFile;
    final Embedding embedding;
    final URI embeddingUrl;
    final String embeddingToken;
    final String embeddingModel;
    final String embeddingField;
    final int dimensions;
    final int maxRow;
    final int maxBuffer;
    final int maxBody;
    final int maxChunks;
    final int connectTimeout;
    final int readTimeout;
    final int requestTimeout;
    final int flushTimeout;
    final int maxAttempts;
    final String collection;
    final String fingerprint;

    ChromaConfig(ReadonlyConfig input, TablePath table) {
        URI server = endpoint(input.get(ENDPOINT), true, "endpoint");
        String token = checkToken(input.get(TOKEN), true, "token");
        String username = input.get(USERNAME);
        String password = input.get(PASSWORD);
        if (username.isEmpty() != password.isEmpty() || !token.isEmpty() && !username.isEmpty()) {
            throw invalid("configure either token or both username and password");
        }
        if (!token.isEmpty()) {
            authHeader = CLOUD_TOKEN;
            authorization = token;
        } else if (!username.isEmpty()) {
            if (username.indexOf(':') >= 0 || !validBasic(username) || !validBasic(password)) {
                throw invalid("invalid Basic username or password");
            }
            authHeader = BEARER;
            authorization =
                    "Basic "
                            + Base64.getEncoder()
                                    .encodeToString(
                                            (username + ":" + password)
                                                    .getBytes(StandardCharsets.UTF_8));
        } else {
            authHeader = null;
            authorization = "";
        }
        if (!token.isEmpty() && !"https".equalsIgnoreCase(server.getScheme())) {
            throw invalid("Chroma Cloud token requires HTTPS");
        }
        String tenant = pathName(input.get(TENANT), "tenant");
        String database = pathName(input.get(DATABASE), "database");
        collection = name(input.get(COLLECTION), "collection");
        String prefix = server.getRawPath().replaceFirst("/+$", "");
        collectionsUrl =
                server.resolve(
                        prefix
                                + "/api/v2/tenants/"
                                + tenant
                                + "/databases/"
                                + database
                                + "/collections");
        trustCertificate = certificate(input.get(TLS_TRUST_CERTIFICATE));
        batchSize = number(input, BATCH_SIZE, 1, 128);
        mode = parse(input.get(MODE), Mode::valueOf, "mode");
        namespace =
                scope(
                        input.get(NAMESPACE).isEmpty() && table != null
                                ? coalesce(table.getDatabaseName())
                                : input.get(NAMESPACE),
                        true);
        stream =
                scope(
                        input.get(STREAM).isEmpty() && table != null
                                ? table.getTableName()
                                : input.get(STREAM),
                        false);
        namespaceField = optionalPath(input.get(NAMESPACE_FIELD));
        streamField = optionalPath(input.get(STREAM_FIELD));
        if (mode == Mode.OVERWRITE && (!namespaceField.isEmpty() || !streamField.isEmpty())) {
            throw invalid("overwrite requires a configured static namespace and stream");
        }
        primaryKeys = paths(input.get(PRIMARY_KEYS));
        if (mode == Mode.APPEND_DEDUP && primaryKeys.isEmpty()) {
            throw invalid("append_dedup requires nonempty primary_keys");
        }
        if (primaryKeys.stream().anyMatch(ChromaPaths::wildcard)) {
            throw invalid("primary_keys must use literal paths");
        }
        textFields = paths(input.get(TEXT_FIELDS));
        metadataFields = paths(input.get(METADATA_FIELDS));
        Map<String, String> mappings = new TreeMap<>(input.get(FIELD_NAME_MAPPINGS));
        if (mappings.size() > 64
                || new LinkedHashSet<>(mappings.values()).size() != mappings.size()
                || mappings.entrySet().stream()
                        .anyMatch(entry -> !field(entry.getKey()) || !field(entry.getValue()))) {
            throw invalid(
                    "field_name_mappings must rename at most 64 valid fields to distinct destinations");
        }
        rename = Collections.unmodifiableMap(mappings);
        omitText = input.get(OMIT_RAW_TEXT);
        splitter = parse(input.get(SPLITTER), Splitter::valueOf, "splitter");
        separators = List.copyOf(input.get(SEPARATORS));
        if (separators.size() > 16
                || new LinkedHashSet<>(separators).size() != separators.size()
                || separators.stream().anyMatch(s -> s.length() > 64)
                || (separators.contains("") && !separators.get(separators.size() - 1).isEmpty())) {
            throw invalid(
                    "separators must have at most 16 distinct values with an optional trailing empty separator");
        }
        keepSeparator = input.get(KEEP_SEPARATOR);
        markdownLevel = number(input, MARKDOWN_LEVEL, 1, 6);
        codeLanguage = input.get(CODE_LANGUAGE);
        if (splitter == Splitter.CODE && !ChromaSplitter.supportedLanguage(codeLanguage)) {
            throw invalid("code_language is required for code splitting");
        }
        chunkSize = number(input, CHUNK_SIZE, 1, 8191);
        overlap = number(input, CHUNK_OVERLAP, 0, chunkSize - 1);
        tokenizerFile = input.get(TOKENIZER_DATA_FILE);
        embedding = parse(input.get(EMBEDDING_MODE), Embedding::valueOf, "embedding_mode");
        embeddingField = optionalPath(input.get(EMBEDDING_FIELD));
        if (embedding == Embedding.FROM_FIELD && embeddingField.isEmpty()) {
            throw invalid("from_field requires embedding_field");
        }
        dimensions =
                embedding.dimension == 0
                        ? number(input, EMBEDDING_DIMENSIONS, 1, 4096)
                        : embedding.dimension;
        if (embedding.dimension != 0
                && input.get(EMBEDDING_DIMENSIONS) != 0
                && input.get(EMBEDDING_DIMENSIONS) != embedding.dimension) {
            throw invalid("embedding dimensions disagree with the selected fixed model");
        }
        embeddingToken =
                embedding.remote
                        ? checkToken(
                                input.get(EMBEDDING_TOKEN),
                                embedding == Embedding.OPENAI_COMPATIBLE,
                                "embedding_secret_key")
                        : "";
        String base = input.get(EMBEDDING_URL);
        switch (embedding) {
            case OPENAI:
                embeddingUrl = provider(base, "api.openai.com").resolve("/v1/embeddings");
                embeddingModel = ADA;
                break;
            case COHERE:
                embeddingUrl = provider(base, "api.cohere.com").resolve("/v2/embed");
                embeddingModel = "embed-english-v3.0";
                break;
            case AZURE_OPENAI:
                embeddingUrl =
                        endpoint(base, false, "embedding_url").resolve("/openai/v1/embeddings");
                embeddingModel = input.get(EMBEDDING_DEPLOYMENT);
                if (!DEPLOYMENT.matcher(embeddingModel).matches()) {
                    throw invalid("azure_openai requires a valid embedding_deployment");
                }
                break;
            case OPENAI_COMPATIBLE:
                URI compatible = endpoint(base, true, "embedding_url");
                String path = compatible.getRawPath().replaceFirst("/+$", "");
                embeddingUrl = compatible.resolve(path + "/embeddings");
                embeddingModel = input.get(EMBEDDING_MODEL);
                if (embeddingModel.isBlank() || embeddingModel.length() > 256) {
                    throw invalid("openai_compatible requires an embedding_model");
                }
                break;
            default:
                embeddingUrl = null;
                embeddingModel = "";
        }
        if (embeddingUrl != null
                && !embeddingToken.isEmpty()
                && !"https".equalsIgnoreCase(embeddingUrl.getScheme())) {
            throw invalid("credentialed embedding requests require HTTPS");
        }
        maxRow = number(input, MAX_ROW_BYTES, 256, 4194304);
        maxBuffer = number(input, MAX_BUFFER_BYTES, 1024, 33554432);
        maxBody = number(input, MAX_BODY_BYTES, 1024, 8388608);
        maxChunks = number(input, MAX_CHUNKS_PER_ROW, 1, 500);
        connectTimeout = number(input, CONNECT_TIMEOUT, 1, 300000);
        readTimeout = number(input, READ_TIMEOUT, 1, 300000);
        requestTimeout = number(input, REQUEST_TIMEOUT, 1, 300000);
        flushTimeout = number(input, FLUSH_TIMEOUT, 1, 600000);
        maxAttempts = number(input, MAX_ATTEMPTS, 1, 10);
        fingerprint =
                ChromaJson.identity(
                        Arrays.asList(
                                collectionsUrl.toASCIIString(),
                                collection,
                                authHeader == null ? "" : authHeader,
                                batchSize,
                                tokenizerFile,
                                mode.name(),
                                namespace,
                                stream,
                                namespaceField,
                                streamField,
                                primaryKeys,
                                textFields,
                                metadataFields,
                                rename,
                                omitText,
                                splitter.name(),
                                separators,
                                keepSeparator,
                                markdownLevel,
                                codeLanguage,
                                chunkSize,
                                overlap,
                                embedding.name(),
                                embeddingUrl == null ? "" : embeddingUrl.toASCIIString(),
                                embeddingModel,
                                embeddingField,
                                dimensions));
    }

    private static URI provider(String value, String officialHost) {
        URI result =
                endpoint(
                        value.isEmpty() ? "https://" + officialHost : value,
                        false,
                        "embedding_url");
        if (!officialHost.equalsIgnoreCase(result.getHost())) {
            throw invalid("embedding_url must use the selected provider hostname");
        }
        return result;
    }

    private static URI endpoint(String value, boolean allowPath, String option) {
        try {
            URI result = URI.create(value);
            String path = result.getRawPath();
            if (("https".equalsIgnoreCase(result.getScheme())
                            || allowPath && "http".equalsIgnoreCase(result.getScheme()))
                    && result.getHost() != null
                    && result.getPort() != 0
                    && result.getPort() <= 65535
                    && result.getRawUserInfo() == null
                    && result.getRawQuery() == null
                    && result.getRawFragment() == null
                    && (path.isEmpty()
                            || "/".equals(path)
                            || allowPath
                                    && path.matches("(/[A-Za-z0-9._~-]+)+/?")
                                    && !path.contains("/../")
                                    && !path.endsWith("/..")
                                    && !path.contains("/./")
                                    && !path.endsWith("/."))) {
                return result;
            }
        } catch (IllegalArgumentException | NullPointerException ignored) {
            // URLs can contain credentials. Only a known option name is reported.
        }
        throw invalid(option + " must be an HTTP(S) origin or supported API base");
    }

    static String scope(String value, boolean canBeEmpty) {
        if (value == null
                || (!canBeEmpty && value.isBlank())
                || value.length() > 256
                || value.codePoints().anyMatch(Character::isISOControl)) {
            throw invalid("invalid namespace or stream");
        }
        return value;
    }

    private static String name(String value, String option) {
        if (value == null
                || !COLLECTION_NAME.matcher(value).matches()
                || value.contains("..")
                || value.matches("(?:[0-9]+\\.){3}[0-9]+")) {
            throw invalid(option + " must be a valid Chroma collection name");
        }
        return value;
    }

    private static String pathName(String value, String option) {
        if (value == null || !value.matches("[A-Za-z0-9_-]{1,128}")) {
            throw invalid(option + " must be a Chroma path identifier");
        }
        return value;
    }

    private static boolean validBasic(String value) {
        return value.length() <= 4096
                && StandardCharsets.UTF_8.newEncoder().canEncode(value)
                && value.codePoints().noneMatch(Character::isISOControl);
    }

    private static String certificate(String value) {
        if (value.isEmpty()) {
            return null;
        }
        try {
            Path file = Path.of(value);
            if (value.length() <= 4096
                    && file.isAbsolute()
                    && file.normalize().getFileName() != null) {
                return file.normalize().toString();
            }
        } catch (InvalidPathException ignored) {
            // The configured path is kept out of the diagnostic.
        }
        throw invalid("tls_trust_certificate must be an absolute engine-local file path");
    }

    private static String checkToken(String value, boolean canBeEmpty, String name) {
        if (value == null
                || !(canBeEmpty && value.isEmpty() || TOKEN_HEADER.matcher(value).matches())) {
            throw invalid(name + " must be an accepted HTTPS credential value");
        }
        return value;
    }

    private static String optionalPath(String input) {
        if (!input.isEmpty() && (!ChromaPaths.valid(input) || ChromaPaths.wildcard(input))) {
            throw invalid("routing and embedding fields require literal row paths");
        }
        return input;
    }

    private static List<String> paths(List<String> input) {
        if (input.size() > 64
                || new LinkedHashSet<>(input).size() != input.size()
                || input.stream().anyMatch(path -> !ChromaPaths.valid(path))) {
            throw invalid("row selectors must contain at most 64 distinct valid paths");
        }
        return List.copyOf(input);
    }

    static boolean field(String value) {
        return value != null
                && !value.isBlank()
                && value.length() <= 256
                && !value.startsWith("$")
                && !value.startsWith("_st_")
                && !value.startsWith("_ab_")
                && !"*".equals(value)
                && value.codePoints().noneMatch(Character::isISOControl);
    }

    private static String coalesce(String value) {
        return value == null ? "" : value;
    }

    private static <T> T parse(String value, Function<String, T> parser, String name) {
        try {
            return parser.apply(value.toUpperCase(Locale.ROOT));
        } catch (IllegalArgumentException | NullPointerException ignored) {
            throw invalid("unsupported " + name);
        }
    }

    private static int number(ReadonlyConfig config, Option<Integer> option, int min, int max) {
        int n = config.get(option);
        if (n < min || n > max) {
            throw invalid(option.key() + " must be between " + min + " and " + max);
        }
        return n;
    }

    static IllegalArgumentException invalid(String message) {
        return new IllegalArgumentException("Chroma sink: " + message);
    }

    /**
     * Indicates how acknowledged records replace or preserve documents in the selected scope.
     * Scoped deletion only accompanies overwrite or primary-key deduplication.
     */
    enum Mode {
        APPEND,
        OVERWRITE,
        APPEND_DEDUP
    }

    /**
     * Selects structural boundaries before enforcing the common GPT-2 token budget. All strategies
     * keep Unicode characters whole.
     */
    enum Splitter {
        SEPARATOR,
        MARKDOWN,
        CODE
    }

    /**
     * Defines the expected dimensions and whether a strategy sends text to another service. Custom
     * models and already embedded fields require explicit dimensions.
     */
    enum Embedding {
        OPENAI(1536, true),
        AZURE_OPENAI(1536, true),
        COHERE(1024, true),
        OPENAI_COMPATIBLE(0, true),
        FROM_FIELD(0, false),
        FAKE(1536, false);

        final int dimension;
        final boolean remote;

        Embedding(int dimension, boolean remote) {
            this.dimension = dimension;
            this.remote = remote;
        }
    }
}
