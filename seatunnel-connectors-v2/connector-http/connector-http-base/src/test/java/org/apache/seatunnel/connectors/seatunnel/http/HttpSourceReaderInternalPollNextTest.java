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
package org.apache.seatunnel.connectors.seatunnel.http;

import org.apache.seatunnel.api.serialization.DeserializationSchema;
import org.apache.seatunnel.api.source.Boundedness;
import org.apache.seatunnel.api.source.Collector;
import org.apache.seatunnel.api.table.type.BasicType;
import org.apache.seatunnel.api.table.type.SeaTunnelDataType;
import org.apache.seatunnel.api.table.type.SeaTunnelRow;
import org.apache.seatunnel.api.table.type.SeaTunnelRowType;
import org.apache.seatunnel.common.utils.JsonUtils;
import org.apache.seatunnel.connectors.seatunnel.common.source.SingleSplitReaderContext;
import org.apache.seatunnel.connectors.seatunnel.http.client.HttpClientProvider;
import org.apache.seatunnel.connectors.seatunnel.http.client.HttpResponse;
import org.apache.seatunnel.connectors.seatunnel.http.config.HttpPaginationType;
import org.apache.seatunnel.connectors.seatunnel.http.config.HttpParameter;
import org.apache.seatunnel.connectors.seatunnel.http.config.HttpRequestMethod;
import org.apache.seatunnel.connectors.seatunnel.http.config.JsonField;
import org.apache.seatunnel.connectors.seatunnel.http.config.PageInfo;
import org.apache.seatunnel.connectors.seatunnel.http.source.HttpSourceReader;
import org.apache.seatunnel.connectors.seatunnel.http.source.SimpleTextDeserializationSchema;
import org.apache.seatunnel.format.json.JsonDeserializationSchema;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.mockito.ArgumentCaptor;
import org.mockito.Mock;
import org.mockito.Mockito;
import org.mockito.MockitoAnnotations;

import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyBoolean;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

public class HttpSourceReaderInternalPollNextTest {
    private HttpParameter httpParameter;
    private JsonField jsonField;
    private SimpleTextDeserializationSchema deserializationSchema;
    private HttpSourceReader httpSourceReader;
    private AutoCloseable mock;
    @Mock private SingleSplitReaderContext context;
    @Mock private Collector<SeaTunnelRow> collector;
    @Mock private HttpClientProvider httpClientProvider;
    @Mock private HttpResponse httpResponse;

    @BeforeEach
    public void setup() throws Exception {
        mock = MockitoAnnotations.openMocks(this);
        when(httpResponse.getCode()).thenReturn(200);
        when(collector.getCheckpointLock()).thenReturn(new Object());
        when(httpClientProvider.execute(
                        anyString(), anyString(), any(), any(), any(), anyBoolean()))
                .thenAnswer(
                        invocation -> {
                            String requestBody = invocation.getArgument(4);
                            if (requestBody != null && requestBody.contains("\"page\":\"1\"")) {
                                when(httpResponse.getContent())
                                        .thenReturn("[{\"key1\":\"v1\",\"key2\":\"v2\"}]");
                            } else {
                                when(httpResponse.getContent()).thenReturn("[]");
                            }
                            when(httpResponse.getCode()).thenReturn(200);
                            return httpResponse;
                        });

        httpParameter = new HttpParameter();
        httpParameter.setUrl("http://test-url.com");
        httpParameter.setMethod(HttpRequestMethod.GET);
        Map<String, String> fields = new HashMap<>();
        fields.put("key1", "$[*].key1");
        fields.put("key2", "$[*].key2");
        jsonField = JsonField.builder().fields(fields).build();

        // Create the schema with two string fields
        SeaTunnelRowType rowType =
                new SeaTunnelRowType(
                        new String[] {"key1", "key2"},
                        new SeaTunnelDataType[] {BasicType.STRING_TYPE, BasicType.STRING_TYPE});
        deserializationSchema = new SimpleTextDeserializationSchema(rowType);
        collector =
                new Collector<SeaTunnelRow>() {
                    @Override
                    public void collect(SeaTunnelRow record) {}

                    @Override
                    public Object getCheckpointLock() {
                        return null;
                    }
                };
    }

    @Test
    public void testPageNumberPlaceHolderRequestBodyUpdate() throws Exception {
        String bodyJson = "{\"page\":\"${page}\",\"limit\":10}";
        httpParameter.setBody(bodyJson);

        PageInfo pageInfo = new PageInfo();
        pageInfo.setPageField("page");
        pageInfo.setPageIndex(1L);
        pageInfo.setBatchSize(1);
        pageInfo.setPageType(HttpPaginationType.PAGE_NUMBER.getCode());
        pageInfo.setUsePlaceholderReplacement(true);
        pageInfo.setTotalPageSize(2L);

        httpSourceReader =
                new HttpSourceReader(
                        httpParameter, context, deserializationSchema, jsonField, null, pageInfo);
        // This creates a real HTTP client. For testing purposes, we need to replace it with a mock.
        httpSourceReader.open();
        httpSourceReader.setHttpClient(httpClientProvider);
        httpSourceReader.internalPollNext(collector);

        // Verify the body was updated correctly
        Assertions.assertEquals("{\"page\":\"2\",\"limit\":10}", httpParameter.getBody());
        Map<String, Object> bodyMap =
                JsonUtils.toMap(JsonUtils.stringToJsonNode(httpParameter.getBody()));
        Assertions.assertEquals("2", bodyMap.get("page"));
        Assertions.assertEquals(10, bodyMap.get("limit"));
        httpSourceReader.close();
    }

    @Test
    public void testCursorPaginationStopsWhenCursorDoesNotAdvance() throws Exception {
        httpParameter.setBody("{\"scrollId\":\"${scrollId}\",\"capacity\":100}");

        PageInfo pageInfo = new PageInfo();
        pageInfo.setPageType(HttpPaginationType.CURSOR.getCode());
        pageInfo.setPageCursorFieldName("scrollId");
        pageInfo.setPageCursorResponseField("$.scrollId");
        pageInfo.setUsePlaceholderReplacement(true);

        when(context.getBoundedness()).thenReturn(Boundedness.BOUNDED);
        AtomicInteger requestCount = new AtomicInteger();
        when(httpClientProvider.execute(
                        anyString(), anyString(), any(), any(), any(), anyBoolean()))
                .thenAnswer(
                        invocation -> {
                            int currentRequest = requestCount.incrementAndGet();
                            if (currentRequest == 1) {
                                return new HttpResponse(
                                        200,
                                        "{\"scrollId\":\"cursor-1\",\"data\":[{\"key1\":\"v1\",\"key2\":\"v2\"}]}");
                            }
                            if (currentRequest == 2) {
                                return new HttpResponse(
                                        200, "{\"scrollId\":\"cursor-1\",\"data\":[]}");
                            }
                            throw new AssertionError(
                                    "Cursor pagination should stop when the cursor does not advance");
                        });

        httpSourceReader =
                new HttpSourceReader(
                        httpParameter, context, deserializationSchema, null, "$.data", pageInfo);
        httpSourceReader.open();
        httpSourceReader.setHttpClient(httpClientProvider);

        httpSourceReader.internalPollNext(collector);

        verify(httpClientProvider, times(2))
                .execute(anyString(), anyString(), any(), any(), any(), anyBoolean());
        verify(context, times(1)).signalNoMoreElement();
        httpSourceReader.close();
    }

    /**
     * Regression test for a content_field extraction bug: {@code jsonConfiguration} enables {@code
     * Option.ALWAYS_RETURN_LIST}, which wraps the resolved value of a *definite* content_field path
     * (e.g. "$.results") inside a synthetic single-element list. Left unhandled, an already-array
     * value such as HubSpot's "$.results" is turned into a double-nested array, and {@link
     * JsonDeserializationSchema#collect} then only unwraps one level, collapsing every element of
     * the array into a single malformed row instead of producing one row per element.
     */
    @Test
    public void testDefiniteArrayContentFieldProducesOneRowPerElement() throws Exception {
        when(httpClientProvider.execute(
                        anyString(), anyString(), any(), any(), any(), anyBoolean()))
                .thenReturn(
                        new HttpResponse(
                                200,
                                "{\"results\":[{\"key1\":\"v1\",\"key2\":\"v2\"},{\"key1\":\"v3\",\"key2\":\"v4\"}]}"));

        SeaTunnelRowType rowType =
                new SeaTunnelRowType(
                        new String[] {"key1", "key2"},
                        new SeaTunnelDataType[] {BasicType.STRING_TYPE, BasicType.STRING_TYPE});
        JsonDeserializationSchema jsonDeserializationSchema =
                new JsonDeserializationSchema(false, false, rowType);

        List<SeaTunnelRow> collected = new ArrayList<>();
        Collector<SeaTunnelRow> capturingCollector =
                new Collector<SeaTunnelRow>() {
                    @Override
                    public void collect(SeaTunnelRow record) {
                        collected.add(record);
                    }

                    @Override
                    public Object getCheckpointLock() {
                        return new Object();
                    }
                };

        httpSourceReader =
                new HttpSourceReader(
                        httpParameter, context, jsonDeserializationSchema, null, "$.results");
        httpSourceReader.open();
        httpSourceReader.setHttpClient(httpClientProvider);
        httpSourceReader.internalPollNext(capturingCollector);

        Assertions.assertEquals(2, collected.size());
        Assertions.assertEquals("v1", collected.get(0).getField(0));
        Assertions.assertEquals("v2", collected.get(0).getField(1));
        Assertions.assertEquals("v3", collected.get(1).getField(0));
        Assertions.assertEquals("v4", collected.get(1).getField(1));
        httpSourceReader.close();
    }

    @Test
    public void testPollIntervalDoesNotHoldCheckpointLock() throws Exception {
        httpParameter.setPollIntervalMillis(60_000);
        when(context.getBoundedness()).thenReturn(Boundedness.UNBOUNDED);
        CountDownLatch polled = new CountDownLatch(1);
        when(httpClientProvider.execute(
                        anyString(), anyString(), any(), any(), any(), anyBoolean()))
                .thenAnswer(
                        invocation -> {
                            polled.countDown();
                            return new HttpResponse(200, "[]");
                        });
        Object checkpointLock = new Object();
        Collector<SeaTunnelRow> lockingCollector =
                new Collector<SeaTunnelRow>() {
                    @Override
                    public void collect(SeaTunnelRow record) {}

                    @Override
                    public Object getCheckpointLock() {
                        return checkpointLock;
                    }
                };

        httpSourceReader =
                new HttpSourceReader(
                        httpParameter, context, deserializationSchema, jsonField, null);
        httpSourceReader.open();
        httpSourceReader.setHttpClient(httpClientProvider);

        ExecutorService executor = Executors.newFixedThreadPool(2);
        try {
            executor.submit(
                    () -> {
                        httpSourceReader.pollNext(lockingCollector);
                        return null;
                    });
            // The request runs while pollNext holds the checkpoint lock
            Assertions.assertTrue(polled.await(10, TimeUnit.SECONDS));
            // A checkpoint barrier must get the lock during the 60 s poll
            // interval, not only after it
            Future<Boolean> barrier =
                    executor.submit(
                            () -> {
                                synchronized (checkpointLock) {
                                    return true;
                                }
                            });
            Assertions.assertTrue(barrier.get(10, TimeUnit.SECONDS));
        } finally {
            executor.shutdownNow();
            httpSourceReader.close();
        }
    }

    @AfterEach
    public void tearDown() throws Exception {
        mock.close();
    }

    /**
     * The response body reaches the format deserializer as bytes, and those bytes must always be
     * UTF-8: the format deserializers decode with UTF-8, so encoding the body with the JVM default
     * charset corrupts non-ASCII values whenever that default is not UTF-8 (the Windows CI legs run
     * JDK 8/11, whose default charset is Cp1252).
     */
    @Test
    public void testResponseBodyIsCollectedAsUtf8RegardlessOfDefaultCharset() throws Exception {
        String body = "[{\"key1\":\"\u4e2d\u6587\u503c\",\"key2\":\"v2\"}]";
        when(httpClientProvider.execute(
                        anyString(), anyString(), any(), any(), any(), anyBoolean()))
                .thenReturn(new HttpResponse(200, body));

        DeserializationSchema<SeaTunnelRow> schema = Mockito.mock(DeserializationSchema.class);
        HttpSourceReader reader =
                new HttpSourceReader(httpParameter, context, schema, null, null, null);
        reader.open();
        reader.setHttpClient(httpClientProvider);

        reader.internalPollNext(collector);

        ArgumentCaptor<byte[]> message = ArgumentCaptor.forClass(byte[].class);
        verify(schema).deserialize(message.capture());
        Assertions.assertEquals(
                body,
                new String(message.getValue(), StandardCharsets.UTF_8),
                "the response body must reach the deserializer as UTF-8 bytes");
        reader.close();
    }
}
