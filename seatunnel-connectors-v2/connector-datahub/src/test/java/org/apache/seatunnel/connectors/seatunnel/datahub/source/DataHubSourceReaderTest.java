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

package org.apache.seatunnel.connectors.seatunnel.datahub.source;

import org.apache.seatunnel.api.configuration.ReadonlyConfig;
import org.apache.seatunnel.api.source.Collector;
import org.apache.seatunnel.api.source.SourceReader;
import org.apache.seatunnel.api.table.catalog.CatalogTable;
import org.apache.seatunnel.api.table.catalog.CatalogTableUtil;
import org.apache.seatunnel.api.table.type.BasicType;
import org.apache.seatunnel.api.table.type.LocalTimeType;
import org.apache.seatunnel.api.table.type.SeaTunnelDataType;
import org.apache.seatunnel.api.table.type.SeaTunnelRow;
import org.apache.seatunnel.api.table.type.SeaTunnelRowType;
import org.apache.seatunnel.connectors.seatunnel.common.source.SingleSplitReaderContext;

import org.junit.jupiter.api.Test;
import org.mockito.ArgumentCaptor;

import com.aliyun.datahub.client.DatahubClient;
import com.aliyun.datahub.client.model.CursorType;
import com.aliyun.datahub.client.model.Field;
import com.aliyun.datahub.client.model.FieldType;
import com.aliyun.datahub.client.model.GetCursorResult;
import com.aliyun.datahub.client.model.GetRecordsResult;
import com.aliyun.datahub.client.model.GetTopicResult;
import com.aliyun.datahub.client.model.RecordEntry;
import com.aliyun.datahub.client.model.RecordSchema;
import com.aliyun.datahub.client.model.RecordType;
import com.aliyun.datahub.client.model.TupleRecordData;

import java.io.IOException;
import java.time.LocalDateTime;
import java.util.Collections;
import java.util.List;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

/**
 * Verifies that the reader resumes at the next unread record and rejects missing sequences.
 *
 * <p>The fixture also exercises name-based projection and timestamp conversion across the Unix
 * epoch.
 */
class DataHubSourceReaderTest {
    private final DatahubClient client = mock(DatahubClient.class);
    private final SourceReader.Context context = mock(SourceReader.Context.class);
    private final RecordSchema schema = new RecordSchema();

    @Test
    void restoresAtNextSequenceAndPreservesNullAndMicroseconds() throws Exception {
        var output = output();
        var reader = reader();
        stubCursor(10, "first");
        when(client.getRecords("project", "topic", "0", schema, "first", 1))
                .thenReturn(page(10, -1L, "first value", "next"));
        reader.pollNext(output);

        var restored = reader();
        restored.addSplits(reader.snapshotState(1));
        stubCursor(11, "restored");
        when(client.getRecords("project", "topic", "0", schema, "restored", 1))
                .thenReturn(page(11, 1L, null, null));
        restored.pollNext(output);

        ArgumentCaptor<SeaTunnelRow> rows = ArgumentCaptor.forClass(SeaTunnelRow.class);
        verify(output, times(2)).collect(rows.capture());
        List<SeaTunnelRow> emitted = rows.getAllValues();
        assertEquals("first value", emitted.get(0).getField(0));
        assertEquals(
                LocalDateTime.of(1969, 12, 31, 23, 59, 59, 999_999_000),
                emitted.get(0).getField(1));
        assertNull(emitted.get(1).getField(0));
        assertEquals(LocalDateTime.of(1970, 1, 1, 0, 0, 0, 1_000), emitted.get(1).getField(1));
        verify(context).signalNoMoreElement();
        verify(client, never()).getCursor("project", "topic", "0", CursorType.SEQUENCE, 12);
    }

    @Test
    void failsWhenTheServerSkipsARequestedSequence() throws Exception {
        var output = output();
        var reader = reader();
        stubCursor(10, "first");
        when(client.getRecords("project", "topic", "0", schema, "first", 1))
                .thenReturn(page(11, 1L, "skipped", "next"));

        assertThrows(IOException.class, () -> reader.pollNext(output));
        verify(output, never()).collect(any(SeaTunnelRow.class));
        verify(context, never()).signalNoMoreElement();
    }

    private DataHubSourceReader reader() throws IOException {
        if (schema.getFields().isEmpty()) {
            schema.addField(new Field("observed_at", FieldType.TIMESTAMP));
            schema.addField(new Field("message", FieldType.STRING));
        }
        GetTopicResult metadata = new GetTopicResult();
        metadata.setRecordType(RecordType.TUPLE);
        metadata.setRecordSchema(schema);
        when(client.getTopic("project", "topic")).thenReturn(metadata);
        CatalogTable table =
                CatalogTableUtil.getCatalogTable(
                        "test",
                        new SeaTunnelRowType(
                                new String[] {"message", "observed_at"},
                                new SeaTunnelDataType<?>[] {
                                    BasicType.STRING_TYPE, LocalTimeType.LOCAL_DATE_TIME_TYPE
                                }));
        ReadonlyConfig options =
                ReadonlyConfig.fromMap(
                        Map.of(
                                "project",
                                "project",
                                "topic",
                                "topic",
                                "shard_id",
                                "0",
                                "fetch_size",
                                1,
                                "start_sequence",
                                10L,
                                "end_sequence",
                                12L));
        DataHubSourceReader reader =
                new DataHubSourceReader(
                        new SingleSplitReaderContext(context), options, table, client);
        reader.open();
        return reader;
    }

    private void stubCursor(long sequence, String value) {
        var cursor = new GetCursorResult();
        cursor.setCursor(value);
        cursor.setSequence(sequence);
        when(client.getCursor("project", "topic", "0", CursorType.SEQUENCE, sequence))
                .thenReturn(cursor);
    }

    private GetRecordsResult page(long sequence, long micros, String message, String next) {
        var tuple = new TupleRecordData(schema);
        tuple.setField(0, micros);
        tuple.setField(1, message);
        var entry = new RecordEntry();
        entry.setRecordData(tuple);
        entry.setSequence(sequence);
        var page = new GetRecordsResult();
        page.setRecordCount(1);
        page.setRecords(Collections.singletonList(entry));
        page.setNextCursor(next);
        return page;
    }

    @SuppressWarnings("unchecked")
    private static Collector<SeaTunnelRow> output() {
        Collector<SeaTunnelRow> output = mock(Collector.class);
        when(output.getCheckpointLock()).thenReturn(new Object());
        return output;
    }
}
