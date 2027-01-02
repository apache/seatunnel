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

package org.apache.seatunnel.connectors.seatunnel.http.source;

import org.apache.seatunnel.shade.com.fasterxml.jackson.core.type.TypeReference;
import org.apache.seatunnel.shade.com.google.common.annotations.VisibleForTesting;
import org.apache.seatunnel.shade.com.google.common.base.Strings;

import org.apache.seatunnel.api.serialization.DeserializationSchema;
import org.apache.seatunnel.api.source.Boundedness;
import org.apache.seatunnel.api.source.Collector;
import org.apache.seatunnel.api.table.type.SeaTunnelRow;
import org.apache.seatunnel.common.utils.JsonUtils;
import org.apache.seatunnel.connectors.seatunnel.common.source.AbstractSingleSplitReader;
import org.apache.seatunnel.connectors.seatunnel.common.source.SingleSplitReaderContext;
import org.apache.seatunnel.connectors.seatunnel.http.client.HttpClientProvider;
import org.apache.seatunnel.connectors.seatunnel.http.client.HttpResponse;
import org.apache.seatunnel.connectors.seatunnel.http.config.HttpPaginationType;
import org.apache.seatunnel.connectors.seatunnel.http.config.HttpParameter;
import org.apache.seatunnel.connectors.seatunnel.http.config.JsonField;
import org.apache.seatunnel.connectors.seatunnel.http.config.PageInfo;
import org.apache.seatunnel.connectors.seatunnel.http.exception.HttpConnectorErrorCode;
import org.apache.seatunnel.connectors.seatunnel.http.exception.HttpConnectorException;
import org.apache.seatunnel.connectors.seatunnel.http.util.JsonPathProcessorFactory;
import org.apache.seatunnel.connectors.seatunnel.http.util.JsonPathUtils;

import org.apache.commons.collections4.MapUtils;

import com.jayway.jsonpath.Configuration;
import com.jayway.jsonpath.JsonPath;
import com.jayway.jsonpath.Option;
import com.jayway.jsonpath.ReadContext;
import lombok.Setter;
import lombok.extern.slf4j.Slf4j;

import java.io.BufferedReader;
import java.io.IOException;
import java.io.StringReader;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;

@Slf4j
@Setter
public class HttpSourceReader extends AbstractSingleSplitReader<SeaTunnelRow> {
    protected final SingleSplitReaderContext context;
    protected final HttpParameter httpParameter;
    protected HttpClientProvider httpClient;
    private final DeserializationCollector deserializationCollector;
    private static final Option[] DEFAULT_OPTIONS = {
        Option.SUPPRESS_EXCEPTIONS, Option.ALWAYS_RETURN_LIST, Option.DEFAULT_PATH_LEAF_TO_NULL
    };
    private JsonPath[] jsonPaths;
    private final JsonField jsonField;
    private final String contentJson;
    private final Configuration jsonConfiguration =
            Configuration.defaultConfiguration().addOptions(DEFAULT_OPTIONS);
    private boolean noMoreElementFlag = true;
    private Optional<PageInfo> pageInfoOptional = Optional.empty();
    private final boolean binaryMode;
    private final long binaryChunkSize;
    /**
     * Holds the original request body template for placeholder replacement. This ensures that the
     * state is not unintentionally mutated during pagination.
     */
    private String rawBody = null;
    /**
     * Holds the original request params template for placeholder replacement. Without a copy of the
     * raw params, the first {@code updateRequestParam} call replaces the {@code ${pageField}}
     * placeholder (e.g. {@code ${pageIndex}}) with an actual value, so on subsequent pagination
     * iterations the placeholder is gone and the page index never advances, causing an infinite
     * loop (see #11759).
     */
    private Map<String, String> rawParams = null;
    /**
     * Snapshot of the original header template, taken before any pagination placeholder is
     * substituted, so header-based placeholder pagination can be rebuilt on every page (same
     * reasoning as {@link #rawParams}).
     */
    private Map<String, String> rawHeaders = null;

    public HttpSourceReader(
            HttpParameter httpParameter,
            SingleSplitReaderContext context,
            DeserializationSchema<SeaTunnelRow> deserializationSchema,
            JsonField jsonField,
            String contentJson) {
        this(
                httpParameter,
                context,
                deserializationSchema,
                jsonField,
                contentJson,
                null,
                false,
                0L);
    }

    public HttpSourceReader(
            HttpParameter httpParameter,
            SingleSplitReaderContext context,
            DeserializationSchema<SeaTunnelRow> deserializationSchema,
            JsonField jsonField,
            String contentJson,
            PageInfo pageInfo) {
        this(
                httpParameter,
                context,
                deserializationSchema,
                jsonField,
                contentJson,
                pageInfo,
                false,
                0L);
    }

    public HttpSourceReader(
            HttpParameter httpParameter,
            SingleSplitReaderContext context,
            DeserializationSchema<SeaTunnelRow> deserializationSchema,
            JsonField jsonField,
            String contentJson,
            PageInfo pageInfo,
            boolean binaryMode,
            long binaryChunkSize) {
        this.context = context;
        this.httpParameter = httpParameter;
        this.deserializationCollector = new DeserializationCollector(deserializationSchema);
        this.jsonField = jsonField;
        this.contentJson = contentJson;
        this.pageInfoOptional = Optional.ofNullable(pageInfo);
        this.rawBody = httpParameter.getBody();
        this.rawParams =
                httpParameter.getParams() == null ? null : new HashMap<>(httpParameter.getParams());
        this.rawHeaders =
                httpParameter.getHeaders() == null
                        ? null
                        : new HashMap<>(httpParameter.getHeaders());
        this.binaryMode = binaryMode;
        this.binaryChunkSize = binaryChunkSize;

        if (binaryMode && pageInfo != null) {
            throw new HttpConnectorException(
                    HttpConnectorErrorCode.CONFIG_VALIDATION_FAILED,
                    "Binary mode does not support pagination. "
                            + "Please remove pagination configuration or use text mode.");
        }
    }

    /** Subclasses may override to customize the client, e.g. to pace every wire attempt. */
    protected HttpClientProvider createHttpClientProvider() {
        return new HttpClientProvider(httpParameter);
    }

    @Override
    public void open() {
        httpClient = createHttpClientProvider();
    }

    @Override
    public void close() throws IOException {
        if (Objects.nonNull(httpClient)) {
            httpClient.close();
        }
    }

    public void pollAndCollectData(Collector<SeaTunnelRow> output) throws Exception {
        if (binaryMode) {
            pollAndCollectBinaryData(output);
            return;
        }
        HttpResponse response = executeRequest();
        if (response.getCode() >= 200 && response.getCode() <= 207) {
            String content = response.getContent();
            long readSize = 0;
            String cursorData = content;
            if (!Strings.isNullOrEmpty(content)) {
                if (this.httpParameter.isEnableMultilines()) {
                    CountingCollector pageOutput = new CountingCollector(output);
                    cursorData = null;
                    try (BufferedReader bufferedReader =
                            new BufferedReader(new StringReader(content))) {
                        String line;
                        while ((line = bufferedReader.readLine()) != null) {
                            // Blank separators are not records in a paginated response.
                            if (pageInfoOptional.isPresent() && line.trim().isEmpty()) {
                                continue;
                            }
                            collect(pageOutput, line);
                            cursorData = line;
                        }
                    }
                    readSize = pageOutput.count;
                } else {
                    String contentData = collect(output, content);
                    if (pageInfoOptional.isPresent()
                            && !HttpPaginationType.CURSOR
                                    .getCode()
                                    .equals(pageInfoOptional.get().getPageType())
                            && pageInfoOptional.get().getTotalPageSize() <= 0) {
                        // Preserve the existing non-multiline JSON page-size semantics.
                        readSize = JsonUtils.stringToJsonNode(contentData).size();
                    }
                }
            }
            updatePaginationState(cursorData, readSize);
            log.debug(
                    "http client execute success request param:[{}], http response status code:[{}], content:[{}]",
                    httpParameter.getParams(),
                    response.getCode(),
                    response.getContent());
        } else {
            String msg =
                    String.format(
                            "http client execute exception, http response status code:[%s], content:[%s]",
                            response.getCode(), response.getContent());
            throw new HttpConnectorException(HttpConnectorErrorCode.REQUEST_FAILED, msg);
        }
    }

    private void pollAndCollectBinaryData(Collector<SeaTunnelRow> output) throws Exception {
        int statusCode =
                httpClient.executeBinaryStreaming(
                        this.httpParameter.getUrl(),
                        this.httpParameter.getMethod().getMethod(),
                        this.httpParameter.getHeaders(),
                        this.httpParameter.getParams(),
                        this.httpParameter.getBody(),
                        this.httpParameter.isKeepParamsAsForm(),
                        binaryChunkSize,
                        httpParameter.getUrl(),
                        row -> output.collect(new SeaTunnelRow(row)));
        if (statusCode >= 200 && statusCode <= 207) {
            noMoreElementFlag = true;
        } else {
            String msg = String.format("http binary request failed, status code:[%s]", statusCode);
            throw new HttpConnectorException(HttpConnectorErrorCode.REQUEST_FAILED, msg);
        }
    }

    protected HttpResponse executeBinaryRequest() throws Exception {
        return httpClient.executeBinary(
                this.httpParameter.getUrl(),
                this.httpParameter.getMethod().getMethod(),
                this.httpParameter.getHeaders(),
                this.httpParameter.getParams(),
                this.httpParameter.getBody(),
                this.httpParameter.isKeepParamsAsForm());
    }

    protected HttpResponse executeRequest() throws Exception {
        return httpClient.execute(
                this.httpParameter.getUrl(),
                this.httpParameter.getMethod().getMethod(),
                this.httpParameter.getHeaders(),
                this.httpParameter.getParams(),
                this.httpParameter.getBody(),
                this.httpParameter.isKeepParamsAsForm());
    }

    @VisibleForTesting
    public void updateRequestParam(PageInfo pageInfo, boolean usePlaceholderReplacement) {
        // 1. keep page param as http param
        if (this.httpParameter.isKeepPageParamAsHttpParam()) {
            if (this.httpParameter.getParams() == null) {
                httpParameter.setParams(new HashMap<>());
            }
            // keep page cursor as http param
            if (pageInfo.getPageCursorFieldName() != null && pageInfo.getCursor() != null) {
                this.httpParameter
                        .getParams()
                        .put(pageInfo.getPageCursorFieldName(), pageInfo.getCursor());
            }

            // keep page index as http param
            if (pageInfo.getPageField() != null && pageInfo.getPageIndex() != null) {
                this.httpParameter
                        .getParams()
                        .put(pageInfo.getPageField(), pageInfo.getPageIndex().toString());
            }
            return;
        }
        Long pageValue = pageInfo.getPageIndex();
        String pageField = pageInfo.getPageField();

        // Process headers
        if (MapUtils.isNotEmpty(this.httpParameter.getHeaders())) {
            if (usePlaceholderReplacement && rawHeaders != null) {
                // Same template rebuild as for params: a header such as
                // "X-Page: ${pageIndex}" would otherwise lose its placeholder after the first
                // substitution and the page would never advance (#11759).
                this.httpParameter.setHeaders(
                        rebuildFromTemplate(rawHeaders, pageInfo, pageField, pageValue));
            } else {
                processPageMap(
                        this.httpParameter.getHeaders(),
                        pageField,
                        pageValue.toString(),
                        usePlaceholderReplacement);

                processPageMap(
                        this.httpParameter.getHeaders(),
                        pageInfo.getPageCursorFieldName(),
                        pageInfo.getCursor(),
                        usePlaceholderReplacement);
            }
        }
        // if not set keepPageParamAsHttpParam, but page field is in params, then set page index as
        if (MapUtils.isNotEmpty(this.httpParameter.getParams())) {
            if (usePlaceholderReplacement && rawParams != null) {
                // Rebuild params from the raw template on every pagination iteration. Re-using the
                // already-mutated params map would drop the ${pageField} placeholder after the
                // first
                // call, so the page index would never advance (causing an infinite loop, see
                // #11759).
                this.httpParameter.setParams(
                        rebuildFromTemplate(rawParams, pageInfo, pageField, pageValue));
            } else {
                processPageMap(
                        this.httpParameter.getParams(),
                        pageField,
                        pageValue.toString(),
                        usePlaceholderReplacement);
                processPageMap(
                        this.httpParameter.getParams(),
                        pageInfo.getPageCursorFieldName(),
                        pageInfo.getCursor(),
                        usePlaceholderReplacement);
            }
        }

        // 2. param in body
        if (!Strings.isNullOrEmpty(this.rawBody)) {
            String processedBody =
                    processBodyString(
                            this.rawBody, pageField, pageValue, usePlaceholderReplacement);
            // Process cursor if available
            if (pageInfo.getPageCursorFieldName() != null && pageInfo.getCursor() != null) {
                processedBody =
                        processBodyString(
                                processedBody,
                                pageInfo.getPageCursorFieldName(),
                                pageInfo.getCursor(),
                                usePlaceholderReplacement);
            }

            // Update the body string
            this.httpParameter.setBody(processedBody);
        }
    }

    /**
     * Replace placeholder in a string value
     *
     * @param value The string value that may contain a placeholder
     * @param pageField The page field name
     * @param pageValue The page value to replace the placeholder with
     * @return The string with placeholder replaced, or null if no placeholder found
     */
    /**
     * Rebuilds a params/headers map from its untouched template, substituting the page-field and
     * cursor placeholders for the current page. Entries without a placeholder are copied as-is.
     */
    private Map<String, String> rebuildFromTemplate(
            Map<String, String> template, PageInfo pageInfo, String pageField, Long pageValue) {
        Map<String, String> rebuilt = new HashMap<>();
        for (Map.Entry<String, String> entry : template.entrySet()) {
            String value = entry.getValue();
            String replaced = replacePlaceholder(value, pageField, pageValue);
            if (replaced == null) {
                replaced = value;
            }
            if (pageInfo.getPageCursorFieldName() != null && pageInfo.getCursor() != null) {
                String cursorReplaced =
                        replacePlaceholder(
                                replaced, pageInfo.getPageCursorFieldName(), pageInfo.getCursor());
                if (cursorReplaced != null) {
                    replaced = cursorReplaced;
                }
            }
            rebuilt.put(entry.getKey(), replaced);
        }
        return rebuilt;
    }

    private String replacePlaceholder(String value, String pageField, Object pageValue) {
        if (value == null || pageField == null || !value.contains("${" + pageField + "}")) {
            return value;
        }

        String placeholder = "${" + pageField + "}";
        int placeholderIndex = value.indexOf(placeholder);
        if (placeholderIndex >= 0) {
            String prefix = value.substring(0, placeholderIndex);
            String suffix = value.substring(placeholderIndex + placeholder.length());
            return prefix + pageValue + suffix;
        }
        return value;
    }

    private void processPageMap(
            Map<String, String> map,
            String pageField,
            String pageValue,
            boolean usePlaceholderReplacement) {
        if (usePlaceholderReplacement) {
            // Placeholder replacement
            Map<String, String> updatedMap = new HashMap<>();
            for (Map.Entry<String, String> entry : map.entrySet()) {
                String key = entry.getKey();
                String value = entry.getValue();
                String replacedValue = replacePlaceholder(value, pageField, pageValue);
                if (replacedValue != null) {
                    updatedMap.put(key, replacedValue);
                }
            }
            map.putAll(updatedMap);
        } else if (pageField != null && map.containsKey(pageField)) {
            // Key-based replacement
            map.put(pageField, pageValue);
        }
    }

    private String processBodyString(
            String bodyString,
            String pageField,
            Object pageValue,
            boolean usePlaceholderReplacement) {
        if (pageField == null || pageValue == null || Strings.isNullOrEmpty(bodyString)) {
            return bodyString;
        }
        if (usePlaceholderReplacement) {
            String unquotedPlaceholder = "${" + pageField + "}";
            if (bodyString.contains(unquotedPlaceholder)) {
                bodyString = bodyString.replace(unquotedPlaceholder, pageValue.toString());
            }

            return bodyString;
        } else {
            // Key-based replacement
            Map<String, Object> bodyMap =
                    JsonUtils.parseObject(bodyString, new TypeReference<Map<String, Object>>() {});
            if (bodyMap != null) {
                processBodyMapRecursively(bodyMap, pageField, pageValue);
                return JsonUtils.toJsonString(bodyMap);
            }
            return bodyString;
        }
    }

    /**
     * Process the body map recursively for key-based parameter replacement.
     *
     * @param bodyMap The body map to process
     * @param pageField The page field name
     * @param pageValue The page value
     */
    private void processBodyMapRecursively(
            Map<String, Object> bodyMap, String pageField, Object pageValue) {
        if (bodyMap.containsKey(pageField)) {
            bodyMap.put(pageField, pageValue);
        }
        for (Map.Entry<String, Object> entry : bodyMap.entrySet()) {
            Object value = entry.getValue();
            if (value instanceof Map) {
                @SuppressWarnings("unchecked")
                Map<String, Object> nestedMap = (Map<String, Object>) value;
                processBodyMapRecursively(nestedMap, pageField, pageValue);
            }
        }
    }

    @Override
    public void pollNext(Collector<SeaTunnelRow> output) throws Exception {
        synchronized (output.getCheckpointLock()) {
            internalPollNext(output);
        }
        // Wait out the poll interval only after the checkpoint lock is
        // released. Sleeping while holding it kept the checkpoint barrier
        // out for the whole interval, so a streaming job's checkpoint expired.
        boolean finished =
                Boundedness.BOUNDED.equals(context.getBoundedness()) && noMoreElementFlag;
        if (!finished && httpParameter.getPollIntervalMillis() > 0) {
            Thread.sleep(httpParameter.getPollIntervalMillis());
        }
    }

    @Override
    public void internalPollNext(Collector<SeaTunnelRow> output) throws Exception {
        try {
            if (pageInfoOptional.isPresent()) {
                noMoreElementFlag = false;
                PageInfo info = pageInfoOptional.get();
                // cursor pagination
                if (HttpPaginationType.CURSOR.getCode().equals(info.getPageType())) {
                    while (!noMoreElementFlag) {
                        updateRequestParam(info, info.isUsePlaceholderReplacement());
                        pollAndCollectData(output);
                        Thread.sleep(10);
                    }
                } else {
                    // default page number pagination
                    Long pageIndex = info.getPageIndex();
                    while (!noMoreElementFlag) {
                        // increment page
                        info.setPageIndex(pageIndex);
                        // set request param
                        updateRequestParam(info, info.isUsePlaceholderReplacement());
                        pollAndCollectData(output);
                        pageIndex += 1;
                        Thread.sleep(10);
                    }
                }
            } else {
                pollAndCollectData(output);
            }
        } finally {
            if (Boundedness.BOUNDED.equals(context.getBoundedness()) && noMoreElementFlag) {
                // signal to the source that we have reached the end of the data.
                log.info("Closed the bounded http source");
                context.signalNoMoreElement();
            }
        }
    }

    /** Deserializes one payload; publication failures propagate before pagination can advance. */
    private String collect(Collector<SeaTunnelRow> output, String data) throws IOException {
        String contentData = data;
        if (contentJson != null) {
            contentData = JsonUtils.stringToJsonNode(getPartOfJson(data)).toString();
        }
        if (jsonField != null && contentJson == null) {
            this.initJsonPath(jsonField);
            contentData = JsonUtils.toJsonNode(parseToMap(decodeJSON(data), jsonField)).toString();
        }
        deserializationCollector.collect(contentData.getBytes(StandardCharsets.UTF_8), output);
        return contentData;
    }

    /**
     * Advances progress once per complete response after all rows have been published. Multiline
     * pages use the last nonblank line for the cursor and the total number of collected rows for
     * page-size termination, so repeated cursors inside one response cannot stop it prematurely.
     */
    private void updatePaginationState(String data, long readSize) throws IOException {
        if (pageInfoOptional.isPresent()) {
            PageInfo pageInfo = pageInfoOptional.get();

            // cursor pagination
            if (HttpPaginationType.CURSOR.getCode().equals(pageInfo.getPageType())) {
                String currentCursor = pageInfo.getCursor();
                // get cursor value from response JSON with fileName
                String cursorResponseField = pageInfo.getPageCursorResponseField();
                String newCursor = null;
                if (!Strings.isNullOrEmpty(data)) {
                    ReadContext context = JsonPath.using(jsonConfiguration).parse(data);
                    List<String> cursorList = context.read(cursorResponseField, List.class);
                    if (cursorList != null && !cursorList.isEmpty()) {
                        newCursor = cursorList.get(0);
                    }
                }
                pageInfo.setCursor(newCursor);
                // If the response cursor is empty or unchanged, the next request cannot make
                // progress.
                noMoreElementFlag =
                        Strings.isNullOrEmpty(newCursor)
                                || Objects.equals(currentCursor, newCursor);
            } else {
                // if not set page pagination is default
                // Determine whether the task is completed by specifying the presence of the 'total
                // page' field
                if (pageInfo.getTotalPageSize() > 0) {
                    noMoreElementFlag = pageInfo.getPageIndex() >= pageInfo.getTotalPageSize();
                } else {
                    // no 'total page' configured
                    // if read size < BatchSize : read finish
                    // if read size = BatchSize : read next page.
                    noMoreElementFlag = readSize < pageInfo.getBatchSize();
                }
            }
        }
    }

    /**
     * Counts only successfully published rows and delegates the checkpoint lock to the real
     * collector.
     */
    private static class CountingCollector implements Collector<SeaTunnelRow> {
        private final Collector<SeaTunnelRow> output;
        private long count;

        private CountingCollector(Collector<SeaTunnelRow> output) {
            this.output = output;
        }

        @Override
        public void collect(SeaTunnelRow record) {
            output.collect(record);
            count++;
        }

        @Override
        public Object getCheckpointLock() {
            return output.getCheckpointLock();
        }
    }

    private List<List<String>> decodeJSON(String data) {
        ReadContext jsonReadContext = JsonPath.using(jsonConfiguration).parse(data);
        return JsonPathProcessorFactory.getProcessor(
                        this.jsonPaths, httpParameter.isJsonFiledMissedReturnNull())
                .processJsonData(jsonReadContext, this.jsonPaths);
    }

    private List<Map<String, String>> parseToMap(List<List<String>> datas, JsonField jsonField) {
        return JsonPathUtils.parseToMap(datas, jsonField);
    }

    private String getPartOfJson(String data) {
        ReadContext jsonReadContext = JsonPath.using(jsonConfiguration).parse(data);
        return JsonUtils.toJsonString(jsonReadContext.read(JsonPath.compile(contentJson)));
    }

    private List<List<String>> dataFlip(List<List<String>> results) {
        List<List<String>> datas = new ArrayList<>();

        for (int i = 0; i < results.size(); i++) {
            List<String> result = results.get(i);
            if (i == 0) {
                for (Object o : result) {
                    String val = o == null ? null : o.toString();
                    List<String> row = new ArrayList<>(jsonPaths.length);
                    row.add(val);
                    datas.add(row);
                }
            } else {
                for (int j = 0; j < result.size(); j++) {
                    Object o = result.get(j);
                    String val = o == null ? null : o.toString();
                    List<String> row = datas.get(j);
                    row.add(val);
                }
            }
        }

        return datas;
    }

    private void initJsonPath(JsonField jsonField) {
        jsonPaths = JsonPathUtils.createJsonPaths(jsonField);
    }
}
