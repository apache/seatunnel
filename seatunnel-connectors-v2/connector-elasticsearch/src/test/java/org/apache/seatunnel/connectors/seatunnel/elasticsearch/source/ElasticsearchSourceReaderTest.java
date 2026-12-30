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

package org.apache.seatunnel.connectors.seatunnel.elasticsearch.source;

import org.apache.seatunnel.shade.com.fasterxml.jackson.databind.ObjectMapper;
import org.apache.seatunnel.shade.com.fasterxml.jackson.databind.node.FloatNode;

import org.apache.seatunnel.api.configuration.ReadonlyConfig;
import org.apache.seatunnel.api.source.Collector;
import org.apache.seatunnel.api.source.SourceReader;
import org.apache.seatunnel.api.table.catalog.CatalogTable;
import org.apache.seatunnel.api.table.catalog.PhysicalColumn;
import org.apache.seatunnel.api.table.catalog.TableIdentifier;
import org.apache.seatunnel.api.table.catalog.TableSchema;
import org.apache.seatunnel.api.table.type.BasicType;
import org.apache.seatunnel.api.table.type.DecimalType;
import org.apache.seatunnel.api.table.type.LocalTimeType;
import org.apache.seatunnel.api.table.type.SeaTunnelDataType;
import org.apache.seatunnel.api.table.type.SeaTunnelRow;
import org.apache.seatunnel.api.table.type.SeaTunnelRowType;
import org.apache.seatunnel.connectors.seatunnel.elasticsearch.client.EsRestClient;
import org.apache.seatunnel.connectors.seatunnel.elasticsearch.config.ElasticsearchConfig;
import org.apache.seatunnel.connectors.seatunnel.elasticsearch.config.SearchTypeEnum;
import org.apache.seatunnel.connectors.seatunnel.elasticsearch.dto.source.ScrollResult;
import org.apache.seatunnel.connectors.seatunnel.elasticsearch.exception.ElasticsearchConnectorException;
import org.apache.seatunnel.connectors.seatunnel.elasticsearch.serialize.source.DefaultSeaTunnelRowDeserializer;
import org.apache.seatunnel.connectors.seatunnel.elasticsearch.serialize.source.ElasticsearchRecord;

import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

import java.lang.reflect.Field;
import java.math.BigDecimal;
import java.time.LocalDateTime;
import java.util.Collections;
import java.util.HashMap;
import java.util.Map;
import java.util.concurrent.ConcurrentLinkedDeque;

import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyInt;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

public class ElasticsearchSourceReaderTest {

    @Test
    public void testCloseSqlCursorWhenSearchWithSqlThrowsException() throws Exception {
        SourceReader.Context context = mock(SourceReader.Context.class);
        ElasticsearchSourceReader reader =
                new ElasticsearchSourceReader(
                        context, ReadonlyConfig.fromMap(Collections.emptyMap()));

        EsRestClient esRestClient = mock(EsRestClient.class);
        injectEsRestClient(reader, esRestClient);

        ScrollResult firstPage = new ScrollResult();
        firstPage.setScrollId("cursor-1");
        firstPage.setDocs(Collections.emptyList());

        when(esRestClient.searchBySql(anyString(), anyInt())).thenReturn(firstPage);
        when(esRestClient.searchWithSql(eq("cursor-1"), any()))
                .thenThrow(new RuntimeException("mock sql scroll exception"));

        reader.addSplits(
                Collections.singletonList(new ElasticsearchSourceSplit("0", createSqlSplit())));

        Collector<SeaTunnelRow> collector = mock(Collector.class);
        when(collector.getCheckpointLock()).thenReturn(new Object());

        Assertions.assertThrows(RuntimeException.class, () -> reader.pollNext(collector));

        verify(esRestClient).closeSqlCursor("cursor-1");
    }

    /**
     * A search hit stores text columns as {@link String} and every other column as a Jackson node.
     * The deserializer resolves each dotted field path once per row type and converts a scalar node
     * without rendering it to a string first, so this test pins the value it produces for each
     * target type and for the columns that still have to go through the string conversion.
     */
    @Test
    public void testDeserializeConvertsDocumentColumnsToRow() throws Exception {
        ObjectMapper mapper = new ObjectMapper();
        SeaTunnelRowType rowType =
                new SeaTunnelRowType(
                        new String[] {
                            "id",
                            "big",
                            "ratio",
                            "small",
                            "tiny",
                            "flag",
                            "score",
                            "name",
                            "price",
                            "created",
                            "meta.key",
                            "text_id",
                            "missing",
                            "meta.absent"
                        },
                        new SeaTunnelDataType[] {
                            BasicType.INT_TYPE,
                            BasicType.LONG_TYPE,
                            BasicType.DOUBLE_TYPE,
                            BasicType.SHORT_TYPE,
                            BasicType.BYTE_TYPE,
                            BasicType.BOOLEAN_TYPE,
                            BasicType.FLOAT_TYPE,
                            BasicType.STRING_TYPE,
                            new DecimalType(10, 2),
                            LocalTimeType.LOCAL_DATE_TIME_TYPE,
                            BasicType.STRING_TYPE,
                            BasicType.STRING_TYPE,
                            BasicType.STRING_TYPE,
                            BasicType.STRING_TYPE
                        });

        Map<String, Object> doc = new HashMap<>();
        doc.put("id", mapper.readTree("7"));
        doc.put("big", mapper.readTree("9000000000"));
        doc.put("ratio", mapper.readTree("2.5"));
        doc.put("small", mapper.readTree("12"));
        doc.put("tiny", mapper.readTree("3"));
        doc.put("flag", mapper.readTree("true"));
        doc.put("score", FloatNode.valueOf(1.5f));
        doc.put("name", "alice");
        doc.put("price", mapper.readTree("12.34"));
        doc.put("created", "2024-01-02 03:04:05");
        doc.put("meta", mapper.readTree("{\"key\":\"nested\"}"));
        doc.put("text_id", mapper.readTree("42"));

        SeaTunnelRow row =
                new DefaultSeaTunnelRowDeserializer(rowType)
                        .deserialize(
                                new ElasticsearchRecord(
                                        doc, Collections.emptyList(), "test_database.test_table"));

        Assertions.assertEquals(Integer.valueOf(7), row.getField(0));
        Assertions.assertEquals(Long.valueOf(9000000000L), row.getField(1));
        Assertions.assertEquals(Double.valueOf(2.5d), row.getField(2));
        Assertions.assertEquals(Short.valueOf((short) 12), row.getField(3));
        Assertions.assertEquals(Byte.valueOf((byte) 3), row.getField(4));
        Assertions.assertEquals(Boolean.TRUE, row.getField(5));
        Assertions.assertEquals(Float.valueOf(1.5f), row.getField(6));
        Assertions.assertEquals("alice", row.getField(7));
        Assertions.assertEquals(new BigDecimal("12.34"), row.getField(8));
        Assertions.assertEquals(LocalDateTime.of(2024, 1, 2, 3, 4, 5), row.getField(9));
        Assertions.assertEquals("nested", row.getField(10));
        Assertions.assertEquals("42", row.getField(11));
        Assertions.assertNull(row.getField(12));
        Assertions.assertNull(row.getField(13));
        Assertions.assertEquals("test_database.test_table", row.getTableId());
    }

    /**
     * An integral value outside the range of the target type keeps failing exactly as it did when
     * the value was parsed from its string form, instead of being silently truncated.
     */
    @Test
    public void testDeserializeRejectsIntegralValueOutOfRange() throws Exception {
        SeaTunnelRowType rowType =
                new SeaTunnelRowType(
                        new String[] {"id"}, new SeaTunnelDataType[] {BasicType.INT_TYPE});
        Map<String, Object> doc = new HashMap<>();
        doc.put("id", new ObjectMapper().readTree("3000000000"));

        DefaultSeaTunnelRowDeserializer deserializer = new DefaultSeaTunnelRowDeserializer(rowType);
        ElasticsearchRecord record =
                new ElasticsearchRecord(doc, Collections.emptyList(), "test_database.test_table");

        Assertions.assertThrows(
                ElasticsearchConnectorException.class, () -> deserializer.deserialize(record));
    }

    /**
     * A date column accepts an epoch millisecond value as well as the literal formats the connector
     * documents, and still rejects a format it cannot parse.
     */
    @Test
    public void testDeserializeDateColumn() throws Exception {
        SeaTunnelRowType rowType =
                new SeaTunnelRowType(
                        new String[] {"created"},
                        new SeaTunnelDataType[] {LocalTimeType.LOCAL_DATE_TIME_TYPE});

        Assertions.assertEquals(
                LocalDateTime.ofInstant(
                        java.time.Instant.ofEpochMilli(1700000000000L),
                        java.time.ZoneId.systemDefault()),
                deserializeDate(rowType, "1700000000000"));
        Assertions.assertEquals(
                LocalDateTime.of(2024, 1, 2, 3, 4, 5),
                deserializeDate(rowType, "2024-01-02 03:04:05"));
        Assertions.assertEquals(
                LocalDateTime.of(2024, 1, 2, 3, 4, 5),
                deserializeDate(rowType, "2024-01-02T03:04:05Z"));
        Assertions.assertEquals(
                LocalDateTime.of(2024, 1, 2, 0, 0, 0), deserializeDate(rowType, "2024-01-02"));
        Assertions.assertThrows(
                ElasticsearchConnectorException.class,
                () -> deserializeDate(rowType, "1700000000000000000000"));
        // The epoch grammar is the one of Long.parseLong: leading zeros are valid beyond the
        // length of a long and Unicode decimal digits are digits too.
        Assertions.assertEquals(
                LocalDateTime.ofInstant(
                        java.time.Instant.ofEpochMilli(1L), java.time.ZoneId.systemDefault()),
                deserializeDate(rowType, "00000000000000000000001"));
        Assertions.assertEquals(
                LocalDateTime.ofInstant(
                        java.time.Instant.ofEpochMilli(123L), java.time.ZoneId.systemDefault()),
                deserializeDate(rowType, "\u0661\u0662\u0663"));
    }

    /**
     * A declared column whose name is only dots has no path segment, so the document cannot contain
     * it and the column stays null instead of failing the read.
     */
    @Test
    public void testDeserializeKeepsAnEmptyFieldPathNull() throws Exception {
        SeaTunnelRowType rowType =
                new SeaTunnelRowType(
                        new String[] {".", "id"},
                        new SeaTunnelDataType[] {BasicType.STRING_TYPE, BasicType.INT_TYPE});
        Map<String, Object> doc = new HashMap<>();
        doc.put("id", new ObjectMapper().readTree("7"));

        SeaTunnelRow row =
                new DefaultSeaTunnelRowDeserializer(rowType)
                        .deserialize(
                                new ElasticsearchRecord(
                                        doc, Collections.emptyList(), "test_database.test_table"));

        Assertions.assertNull(row.getField(0));
        Assertions.assertEquals(Integer.valueOf(7), row.getField(1));
    }

    /** The split and the no-more-splits signal arrive right after the reader saw an empty queue. */
    @Test
    public void testSplitArrivingAfterAnEmptyPollIsNotLost() throws Exception {
        SourceReader.Context context = mock(SourceReader.Context.class);
        ElasticsearchSourceReader reader =
                new ElasticsearchSourceReader(
                        context, ReadonlyConfig.fromMap(Collections.emptyMap()));
        ElasticsearchSourceSplit split = new ElasticsearchSourceSplit("0", createSqlSplit());
        reader.splits =
                new ConcurrentLinkedDeque<ElasticsearchSourceSplit>() {
                    @Override
                    public ElasticsearchSourceSplit poll() {
                        ElasticsearchSourceSplit next = super.poll();
                        if (next == null) {
                            reader.addSplits(Collections.singletonList(split));
                            reader.handleNoMoreSplits();
                        }
                        return next;
                    }
                };
        Collector<SeaTunnelRow> collector = mock(Collector.class);
        when(collector.getCheckpointLock()).thenReturn(new Object());

        reader.pollNext(collector);

        verify(context, never()).signalNoMoreElement();
        Assertions.assertEquals(Collections.singletonList(split), reader.snapshotState(1L));
    }

    private static Object deserializeDate(SeaTunnelRowType rowType, String value) {
        Map<String, Object> doc = new HashMap<>();
        doc.put("created", value);
        return new DefaultSeaTunnelRowDeserializer(rowType)
                .deserialize(
                        new ElasticsearchRecord(
                                doc, Collections.emptyList(), "test_database.test_table"))
                .getField(0);
    }

    private static ElasticsearchConfig createSqlSplit() {
        ElasticsearchConfig config = new ElasticsearchConfig();
        config.setIndex("test_index");
        config.setSqlQuery("SELECT id FROM test_index");
        config.setScrollSize(100);
        config.setSearchType(SearchTypeEnum.SQL);
        config.setSource(Collections.singletonList("id"));
        config.setCatalogTable(createCatalogTable());
        return config;
    }

    private static CatalogTable createCatalogTable() {
        return CatalogTable.of(
                TableIdentifier.of("test_catalog", "test_database", "test_table"),
                TableSchema.builder()
                        .column(
                                PhysicalColumn.of(
                                        "id", BasicType.INT_TYPE, (Long) null, true, null, ""))
                        .build(),
                Collections.emptyMap(),
                Collections.emptyList(),
                "");
    }

    private static void injectEsRestClient(ElasticsearchSourceReader reader, EsRestClient client)
            throws Exception {
        Field field = ElasticsearchSourceReader.class.getDeclaredField("esRestClient");
        field.setAccessible(true);
        field.set(reader, client);
    }
}
