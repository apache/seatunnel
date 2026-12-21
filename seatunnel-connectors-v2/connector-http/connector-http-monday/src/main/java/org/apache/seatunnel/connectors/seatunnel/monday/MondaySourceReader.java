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

package org.apache.seatunnel.connectors.seatunnel.monday;

import org.apache.seatunnel.shade.com.fasterxml.jackson.core.JsonProcessingException;
import org.apache.seatunnel.shade.com.fasterxml.jackson.databind.DeserializationFeature;
import org.apache.seatunnel.shade.com.fasterxml.jackson.databind.JsonNode;
import org.apache.seatunnel.shade.com.fasterxml.jackson.databind.ObjectMapper;
import org.apache.seatunnel.shade.com.fasterxml.jackson.databind.node.ObjectNode;
import org.apache.seatunnel.shade.org.apache.commons.lang3.StringUtils;

import org.apache.seatunnel.api.source.Collector;
import org.apache.seatunnel.api.table.catalog.CatalogTable;
import org.apache.seatunnel.api.table.type.SeaTunnelRow;
import org.apache.seatunnel.common.utils.JsonUtils;
import org.apache.seatunnel.connectors.seatunnel.common.source.SingleSplitReaderContext;
import org.apache.seatunnel.connectors.seatunnel.http.client.HttpResponse;
import org.apache.seatunnel.connectors.seatunnel.http.config.HttpParameter;
import org.apache.seatunnel.connectors.seatunnel.http.config.HttpRequestMethod;
import org.apache.seatunnel.connectors.seatunnel.http.config.HttpSourceOptions;
import org.apache.seatunnel.connectors.seatunnel.http.config.PageInfo;
import org.apache.seatunnel.connectors.seatunnel.http.exception.HttpConnectorErrorCode;
import org.apache.seatunnel.connectors.seatunnel.http.exception.HttpConnectorException;
import org.apache.seatunnel.connectors.seatunnel.http.source.HttpSourceReader;
import org.apache.seatunnel.format.json.JsonDeserializationSchema;

import com.github.rholder.retry.RetryException;
import com.github.rholder.retry.Retryer;
import com.github.rholder.retry.RetryerBuilder;
import com.github.rholder.retry.StopStrategies;
import com.github.rholder.retry.WaitStrategies;
import com.github.rholder.retry.WaitStrategy;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.TimeUnit;

/** Reads a single board using the shared HTTP client and cursor request mapping. */
public class MondaySourceReader extends HttpSourceReader {
    private static final String PAGE_FIELDS =
            "{ cursor items { id name updated_at column_values { id text value } } }";
    private static final String BOARD_QUERY =
            "query BoardItems($board: ID!, $limit: Int!) {"
                    + " boards(ids: [$board]) { id items_page(limit: $limit) "
                    + PAGE_FIELDS
                    + " } }";
    private static final String NEXT_QUERY =
            "query NextItems($cursor: String!, $limit: Int!) {"
                    + " next_items_page(limit: $limit, cursor: $cursor) "
                    + PAGE_FIELDS
                    + " }";
    // Keep strict parsing local to Monday. A duplicate or trailing cursor can truncate a scan.
    private static final ObjectMapper RESPONSE_MAPPER =
            new ObjectMapper()
                    .enable(
                            DeserializationFeature.FAIL_ON_TRAILING_TOKENS,
                            DeserializationFeature.FAIL_ON_READING_DUP_TREE_KEY,
                            DeserializationFeature.USE_BIG_DECIMAL_FOR_FLOATS);
    private static final WaitStrategy BACKOFF =
            WaitStrategies.exponentialWait(250, 2000, TimeUnit.MILLISECONDS);
    private static final int MAX_PAGES = 10000;
    private static final int MAX_RETRY_SECONDS = 60;
    private final String tableId;
    private final JsonDeserializationSchema schema;
    private final String boardId;
    private final int pageSize;
    private final Retryer<HttpResponse> retryer =
            RetryerBuilder.<HttpResponse>newBuilder()
                    .retryIfResult(
                            response ->
                                    response.getCode() == 429
                                            || response.getCode() == 500
                                            || response.getCode() == 502
                                            || response.getCode() == 503
                                            || response.getCode() == 504)
                    .withStopStrategy(StopStrategies.stopAfterAttempt(4))
                    .withWaitStrategy(
                            attempt ->
                                    retryDelayMillis(
                                            (HttpResponse) attempt.getResult(),
                                            BACKOFF.computeSleepTime(attempt)))
                    .build();

    MondaySourceReader(
            SingleSplitReaderContext context,
            CatalogTable table,
            JsonDeserializationSchema schema,
            String boardId,
            String token,
            int pageSize) {
        super(request(token, pageSize), context, schema, null, null);
        this.schema = schema;
        this.tableId = table.getTablePath().toString();
        this.boardId = boardId;
        this.pageSize = pageSize;
    }

    private static HttpParameter request(String token, int pageSize) {
        HttpParameter parameter = new HttpParameter();
        parameter.setUrl("https://api.monday.com/v2");
        parameter.setMethod(HttpRequestMethod.POST);
        parameter.setConnectTimeoutMs(HttpSourceOptions.CONNECT_TIMEOUT_MS.defaultValue());
        parameter.setSocketTimeoutMs(HttpSourceOptions.SOCKET_TIMEOUT_MS.defaultValue());
        Map<String, String> headers = new HashMap<>();
        headers.put("Content-Type", "application/json");
        headers.put("API-Version", "2026-10");
        headers.put("Authorization", token);
        parameter.setHeaders(headers);
        // HttpSourceReader retains this template and fills in the cursor on subsequent pages.
        ObjectNode body = JsonUtils.createObjectNode().put("query", NEXT_QUERY);
        body.putObject("variables").put("limit", pageSize).putNull("cursor");
        parameter.setBody(body.toString());
        return parameter;
    }

    @Override
    public void updateRequestParam(PageInfo pageInfo, boolean usePlaceholderReplacement) {
        if (pageInfo.getCursor() == null) {
            ObjectNode body = JsonUtils.createObjectNode().put("query", BOARD_QUERY);
            body.putObject("variables").put("board", boardId).put("limit", pageSize);
            httpParameter.setBody(body.toString());
        } else {
            super.updateRequestParam(pageInfo, usePlaceholderReplacement);
        }
    }

    // The generic poll loop logs response bodies and holds the checkpoint lock across requests.
    // Publish only validated pages under the lock. Restarts still replay from the first page.
    @Override
    public void pollNext(Collector<SeaTunnelRow> output) throws Exception {
        Set<String> cursors = new HashSet<>();
        PageInfo info = new PageInfo();
        info.setPageIndex(HttpSourceOptions.START_PAGE_NUMBER.defaultValue());
        info.setPageCursorFieldName("cursor");
        while (!noMoreSplits) {
            updateRequestParam(info, false);
            JsonNode page = readPage(cursors);
            String cursor = page.get("cursor").textValue();
            List<SeaTunnelRow> rows = new ArrayList<>(page.get("items").size());
            for (JsonNode item : page.get("items")) {
                rows.add(toRow(item));
            }
            synchronized (output.getCheckpointLock()) {
                rows.forEach(output::collect);
                info.setCursor(cursor);
                if (cursor == null) {
                    noMoreSplits = true;
                    context.signalNoMoreElement();
                }
            }
        }
    }

    // The shared HTTP response exposes the body, but not the Retry-After header.
    long retryDelayMillis(HttpResponse response, long minimum) {
        if (response.getCode() != 429 || response.getContent() == null) {
            return minimum;
        }
        JsonNode body;
        try {
            body = RESPONSE_MAPPER.readTree(response.getContent());
        } catch (JsonProcessingException notJson) {
            // Gateways can return plain text instead of a GraphQL error.
            return minimum;
        }
        long delay = minimum;
        for (JsonNode hint : body.findValues("retry_in_seconds")) {
            if (!hint.isNumber() && !hint.isTextual()) {
                continue;
            }
            double seconds = hint.asDouble(0);
            if (!Double.isFinite(seconds)) {
                continue;
            }
            if (seconds > MAX_RETRY_SECONDS) {
                throw failure("HTTP 429 retry delay exceeds " + MAX_RETRY_SECONDS + " seconds");
            }
            delay = Math.max(delay, (long) Math.ceil(seconds * 1000));
        }
        return delay;
    }

    /** Retry only the HTTP request. Collection failures must propagate without replaying a page. */
    @Override
    protected HttpResponse executeRequest() throws Exception {
        HttpResponse response;
        try {
            response = retryer.call(super::executeRequest);
        } catch (RetryException exhausted) {
            if (Thread.currentThread().isInterrupted()) {
                throw new InterruptedException("Monday board " + boardId + " retry interrupted");
            }
            throw failure(
                    "retry limit reached, HTTP "
                            + ((HttpResponse) exhausted.getLastFailedAttempt().getResult())
                                    .getCode());
        }
        if (response.getCode() != 200) {
            throw failure("HTTP " + response.getCode());
        }
        if (response.getContent() == null) {
            throw failure("empty response");
        }
        return response;
    }

    private JsonNode readPage(Set<String> cursors) throws Exception {
        HttpResponse response = executeRequest();
        JsonNode page;
        try {
            page = extractPage(RESPONSE_MAPPER.readTree(response.getContent()), cursors.isEmpty());
        } catch (JsonProcessingException invalid) {
            throw failure("invalid JSON response");
        }
        JsonNode cursor = page.path("cursor");
        if (!page.path("items").isArray() || !(cursor.isNull() || cursor.isTextual())) {
            throw failure("invalid item page");
        }
        if (cursor.isTextual()
                && (StringUtils.isBlank(cursor.textValue()) || !cursors.add(cursor.textValue()))) {
            throw failure("empty or repeated cursor");
        }
        // Each non-final page contributes exactly one distinct cursor, including empty pages.
        if (cursors.size() >= MAX_PAGES) {
            throw failure("pagination exceeds " + MAX_PAGES + " pages");
        }
        return page;
    }

    private JsonNode extractPage(JsonNode root, boolean firstPage) {
        if (root == null
                || !root.isObject()
                || (root.has("errors")
                        && (!root.get("errors").isArray() || root.get("errors").size() != 0))) {
            throw failure("invalid GraphQL response or GraphQL errors");
        }
        JsonNode data = root.path("data");
        if (!firstPage) {
            return data.path("next_items_page");
        }
        JsonNode boards = data.path("boards");
        if (!boards.isArray()
                || boards.size() != 1
                || !boardId.equals(boards.get(0).path("id").textValue())) {
            throw failure("requested board missing or inaccessible");
        }
        return boards.get(0).path("items_page");
    }

    private SeaTunnelRow toRow(JsonNode item) {
        JsonNode updated = item.path("updated_at");
        JsonNode columns = item.path("column_values");
        if (StringUtils.isBlank(item.path("id").textValue())
                || !item.path("name").isTextual()
                || !columns.isArray()
                || !(updated.isNull() || updated.isTextual())) {
            throw failure("invalid board item");
        }
        for (JsonNode column : columns) {
            if (StringUtils.isBlank(column.path("id").textValue())
                    || !column.has("value")
                    || !(column.path("text").isNull() || column.path("text").isTextual())) {
                throw failure("invalid column value");
            }
        }
        ObjectNode row =
                JsonUtils.createObjectNode()
                        .put("board_id", boardId)
                        .put("item_id", item.get("id").textValue())
                        .put("name", item.get("name").textValue())
                        .put("updated_at", updated.textValue())
                        .put("column_values", columns.toString());
        SeaTunnelRow record = schema.convertToRowData(row);
        record.setTableId(tableId);
        return record;
    }

    private HttpConnectorException failure(String reason) {
        return new HttpConnectorException(
                HttpConnectorErrorCode.REQUEST_FAILED, "Monday board " + boardId + ": " + reason);
    }
}
