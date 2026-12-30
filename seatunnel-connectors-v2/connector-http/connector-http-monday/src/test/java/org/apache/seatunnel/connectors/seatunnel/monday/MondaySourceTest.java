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

import org.apache.seatunnel.api.common.JobContext;
import org.apache.seatunnel.api.configuration.ReadonlyConfig;
import org.apache.seatunnel.api.source.Boundedness;
import org.apache.seatunnel.api.table.type.BasicType;
import org.apache.seatunnel.api.table.type.SeaTunnelRowType;
import org.apache.seatunnel.common.constants.JobMode;
import org.apache.seatunnel.connectors.seatunnel.common.source.SingleSplitReaderContext;
import org.apache.seatunnel.connectors.seatunnel.http.client.HttpResponse;
import org.apache.seatunnel.connectors.seatunnel.http.exception.HttpConnectorException;

import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;
import org.mockito.Mockito;

import java.util.HashMap;
import java.util.Map;

class MondaySourceTest {
    private final Map<String, Object> options = new HashMap<>();

    MondaySourceTest() {
        options.put("token", "fake-token");
        options.put("board_id", "987654321012345");
    }

    private MondaySource source() {
        return new MondaySource(ReadonlyConfig.fromMap(options));
    }

    @Test
    void schemaAndBoundedness() {
        MondaySource source = source();
        source.setJobContext(new JobContext().setJobMode(JobMode.BATCH));
        Assertions.assertEquals("Monday", source.getPluginName());
        Assertions.assertEquals(Boundedness.BOUNDED, source.getBoundedness());
        SeaTunnelRowType type = source.getProducedCatalogTables().get(0).getSeaTunnelRowType();
        Assertions.assertArrayEquals(
                new String[] {"board_id", "item_id", "name", "updated_at", "column_values"},
                type.getFieldNames());
        for (int i = 0; i < 5; i++) {
            Assertions.assertEquals(BasicType.STRING_TYPE, type.getFieldType(i));
        }
        Assertions.assertThrows(
                HttpConnectorException.class,
                () -> source.setJobContext(new JobContext().setJobMode(JobMode.STREAMING)));
    }

    @Test
    void pageSizeBounds() {
        Assertions.assertEquals(100, MondaySourceOptions.PAGE_SIZE.defaultValue().intValue());
        for (int size : new int[] {1, 500}) {
            options.put("page_size", size);
            Assertions.assertNotNull(source());
        }
        for (int size : new int[] {-1, 0, 501}) {
            options.put("page_size", size);
            Assertions.assertThrows(HttpConnectorException.class, this::source);
        }
    }

    @Test
    void invalidBoard() {
        options.remove("board_id");
        Assertions.assertThrows(HttpConnectorException.class, this::source);
        for (String id : new String[] {"", " ", "0", "10,20", "abc", "-1"}) {
            options.put("board_id", id);
            Assertions.assertThrows(HttpConnectorException.class, this::source);
        }
    }

    @Test
    void invalidToken() {
        options.remove("token");
        Assertions.assertThrows(HttpConnectorException.class, this::source);
        for (String token :
                new String[] {
                    "",
                    " ",
                    "\u3000",
                    "\u00A0",
                    "\u2003\u00A0 ",
                    "\u2003",
                    " \u3000\u2003 ",
                    "fake-token\nheader",
                    "fake-token\r",
                    "fake-token\tvalue",
                    "fake-token\0"
                }) {
            options.put("token", token);
            HttpConnectorException failure =
                    Assertions.assertThrows(HttpConnectorException.class, this::source);
            Assertions.assertFalse(failure.getMessage().contains("fake-token"));
        }
    }

    @Test
    void retryUsesTheLongestRateLimitHintWithoutShorteningBackoff() {
        MondaySourceReader reader =
                source().createReader(Mockito.mock(SingleSplitReaderContext.class));
        HttpResponse limited =
                new HttpResponse(
                        429,
                        "{\"errors\":[{\"extensions\":{\"retry_in_seconds\":1.25}},{\"retry_in_seconds\":1}]}");
        Assertions.assertEquals(1250L, reader.retryDelayMillis(limited, 500));
        Assertions.assertEquals(2000L, reader.retryDelayMillis(limited, 2000));
        Assertions.assertEquals(
                60000L,
                reader.retryDelayMillis(new HttpResponse(429, "{\"retry_in_seconds\":60}"), 500));
        Assertions.assertEquals(
                500L, reader.retryDelayMillis(new HttpResponse(429, "Too many requests"), 500));
        Assertions.assertEquals(
                500L, reader.retryDelayMillis(new HttpResponse(503, limited.getContent()), 500));
    }

    @Test
    void invalidRateLimitHintsDoNotOverrideBackoffOrValidDelays() {
        MondaySourceReader reader =
                source().createReader(Mockito.mock(SingleSplitReaderContext.class));
        for (String body :
                new String[] {
                    null,
                    "{}",
                    "{\"retry_in_seconds\":\"invalid\"}",
                    "{\"retry_in_seconds\":-1}",
                    "{\"retry_in_seconds\":true}",
                    "{\"retry_in_seconds\":\"NaN\"}",
                    "{\"retry_in_seconds\":\"Infinity\"}"
                }) {
            Assertions.assertEquals(
                    500L, reader.retryDelayMillis(new HttpResponse(429, body), 500), body);
        }
        HttpResponse mixed =
                new HttpResponse(
                        429,
                        "{\"errors\":[{\"retry_in_seconds\":\"Infinity\"},{\"retry_in_seconds\":\"1.25\"}]}");
        Assertions.assertEquals(1250L, reader.retryDelayMillis(mixed, 500));
    }
}
