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

package org.apache.seatunnel.connectors.seatunnel.clevertap.source;

import org.apache.seatunnel.shade.com.fasterxml.jackson.databind.JsonNode;
import org.apache.seatunnel.shade.com.google.common.annotations.VisibleForTesting;

import org.apache.seatunnel.api.serialization.DeserializationSchema;
import org.apache.seatunnel.api.source.Collector;
import org.apache.seatunnel.api.table.type.SeaTunnelRow;
import org.apache.seatunnel.common.utils.JsonUtils;
import org.apache.seatunnel.connectors.seatunnel.clevertap.source.config.CleverTapSourceParameter;
import org.apache.seatunnel.connectors.seatunnel.common.source.AbstractSingleSplitReader;
import org.apache.seatunnel.connectors.seatunnel.common.source.SingleSplitReaderContext;
import org.apache.seatunnel.connectors.seatunnel.http.client.HttpClientProvider;
import org.apache.seatunnel.connectors.seatunnel.http.client.HttpResponse;
import org.apache.seatunnel.connectors.seatunnel.http.exception.HttpConnectorErrorCode;
import org.apache.seatunnel.connectors.seatunnel.http.exception.HttpConnectorException;
import org.apache.seatunnel.connectors.seatunnel.http.source.DeserializationCollector;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.util.Collections;

/**
 * Reads one event's records through CleverTap's two-step Get Events API: a POST returns a cursor,
 * then GET calls with that cursor return batches until a response has no {@code next_cursor}.
 */
public class CleverTapSourceReader extends AbstractSingleSplitReader<SeaTunnelRow> {

    // ponytail: fixed wait for "request still in progress"; make configurable if jobs need longer
    static final int IN_PROGRESS_MAX_ATTEMPTS = 30;

    private static final int IN_PROGRESS_CODE = 2;

    private final CleverTapSourceParameter parameter;
    private final SingleSplitReaderContext context;
    private final DeserializationCollector deserializationCollector;
    private HttpClientProvider httpClient;
    private long inProgressWaitMs = 2000L;

    public CleverTapSourceReader(
            CleverTapSourceParameter parameter,
            SingleSplitReaderContext context,
            DeserializationSchema<SeaTunnelRow> deserializationSchema) {
        this(parameter, context, new DeserializationCollector(deserializationSchema));
    }

    @VisibleForTesting
    CleverTapSourceReader(
            CleverTapSourceParameter parameter,
            SingleSplitReaderContext context,
            DeserializationCollector deserializationCollector) {
        this.parameter = parameter;
        this.context = context;
        this.deserializationCollector = deserializationCollector;
    }

    @Override
    public void open() {
        httpClient = new HttpClientProvider(parameter);
    }

    @VisibleForTesting
    void setHttpClient(HttpClientProvider httpClient) {
        this.httpClient = httpClient;
    }

    @VisibleForTesting
    void setInProgressWaitMs(long inProgressWaitMs) {
        this.inProgressWaitMs = inProgressWaitMs;
    }

    @Override
    public void close() throws IOException {
        if (httpClient != null) {
            httpClient.close();
        }
    }

    @Override
    public void internalPollNext(Collector<SeaTunnelRow> output) throws Exception {
        String cursor = requestCursor();
        while (cursor != null) {
            JsonNode page = fetchPage(cursor);
            collectRecords(page, output);
            cursor = textOrNull(page.get("next_cursor"));
        }
        context.signalNoMoreElement();
    }

    private String requestCursor() throws Exception {
        HttpResponse response =
                httpClient.doPost(
                        parameter.getUrl() + "?batch_size=" + parameter.getPageSize(),
                        parameter.getHeaders(),
                        parameter.getBody());
        JsonNode json = parseSuccess(response, "cursor request");
        String cursor = textOrNull(json.get("cursor"));
        if (cursor == null) {
            throw requestFailed("CleverTap cursor request did not return a cursor");
        }
        return cursor;
    }

    private JsonNode fetchPage(String cursor) throws Exception {
        for (int attempt = 1; ; attempt++) {
            HttpResponse response =
                    httpClient.doGet(
                            parameter.getUrl(),
                            parameter.getHeaders(),
                            Collections.singletonMap("cursor", cursor));
            JsonNode json = parse(response);
            if (json != null && json.path("code").asInt(-1) == IN_PROGRESS_CODE) {
                if (attempt >= IN_PROGRESS_MAX_ATTEMPTS) {
                    throw requestFailed(
                            "CleverTap export was still in progress after "
                                    + IN_PROGRESS_MAX_ATTEMPTS
                                    + " attempts");
                }
                Thread.sleep(inProgressWaitMs);
                continue;
            }
            return parseSuccess(response, "page request");
        }
    }

    private void collectRecords(JsonNode page, Collector<SeaTunnelRow> output) throws IOException {
        JsonNode records = page.get("records");
        if (records == null || records.isNull()) {
            return;
        }
        if (!records.isArray()) {
            throw requestFailed("CleverTap response field 'records' must be an array");
        }
        for (JsonNode record : records) {
            deserializationCollector.collect(
                    record.toString().getBytes(StandardCharsets.UTF_8), output);
        }
    }

    private static JsonNode parse(HttpResponse response) {
        String content = response.getContent();
        if (content == null || content.trim().isEmpty()) {
            return null;
        }
        try {
            return JsonUtils.stringToJsonNode(content);
        } catch (Exception e) {
            return null;
        }
    }

    private static JsonNode parseSuccess(HttpResponse response, String step) {
        JsonNode json = parse(response);
        if (json == null) {
            throw requestFailed(
                    "CleverTap "
                            + step
                            + " returned an empty or invalid JSON response (HTTP "
                            + response.getCode()
                            + ")");
        }
        boolean ok = response.getCode() >= 200 && response.getCode() < 300;
        if (!ok || !"success".equals(json.path("status").asText())) {
            throw requestFailed(
                    "CleverTap "
                            + step
                            + " failed with HTTP "
                            + response.getCode()
                            + ": "
                            + json.path("error").asText("unknown error"));
        }
        return json;
    }

    private static String textOrNull(JsonNode node) {
        if (node == null || node.isNull() || node.asText().trim().isEmpty()) {
            return null;
        }
        return node.asText();
    }

    private static HttpConnectorException requestFailed(String message) {
        return new HttpConnectorException(HttpConnectorErrorCode.REQUEST_FAILED, message);
    }
}
