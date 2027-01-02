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

package org.apache.seatunnel.connectors.cdc.base.source.reader.external;

import org.apache.seatunnel.connectors.cdc.base.schema.SchemaChangeResolver;
import org.apache.seatunnel.connectors.cdc.base.source.event.SnapshotSplitWatermark;
import org.apache.seatunnel.connectors.cdc.base.source.offset.Offset;
import org.apache.seatunnel.connectors.cdc.base.source.split.CompletedSnapshotSplitInfo;
import org.apache.seatunnel.connectors.cdc.base.source.split.IncrementalSplit;
import org.apache.seatunnel.connectors.cdc.base.source.split.SourceRecords;
import org.apache.seatunnel.connectors.cdc.base.source.split.SourceSplitBase;
import org.apache.seatunnel.connectors.cdc.base.source.split.wartermark.WatermarkEvent;
import org.apache.seatunnel.connectors.cdc.base.utils.SourceRecordUtils;

import org.apache.kafka.connect.data.Schema;
import org.apache.kafka.connect.data.SchemaBuilder;
import org.apache.kafka.connect.data.Struct;
import org.apache.kafka.connect.source.SourceRecord;

import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;
import org.mockito.stubbing.Answer;

import io.debezium.config.CommonConnectorConfig;
import io.debezium.config.Configuration;
import io.debezium.connector.SourceInfoStructMaker;
import io.debezium.connector.base.ChangeEventQueue;
import io.debezium.data.Envelope;
import io.debezium.heartbeat.Heartbeat;
import io.debezium.heartbeat.HeartbeatFactory;
import io.debezium.jdbc.JdbcConfiguration;
import io.debezium.pipeline.DataChangeEvent;
import io.debezium.relational.TableId;
import io.debezium.schema.TopicSelector;
import io.debezium.util.SchemaNameAdjuster;

import java.lang.reflect.Field;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.Iterator;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicReference;

import static io.debezium.config.CommonConnectorConfig.TRANSACTION_TOPIC;
import static io.debezium.connector.AbstractSourceInfo.DEBEZIUM_CONNECTOR_KEY;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.clearInvocations;
import static org.mockito.Mockito.doReturn;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.spy;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

public class IncrementalSourceStreamFetcherTest {
    private static final Configuration dezConf =
            JdbcConfiguration.create()
                    .with(Heartbeat.HEARTBEAT_INTERVAL, 1)
                    .with(TRANSACTION_TOPIC, "test")
                    .build();
    private static final String UNKNOWN_SCHEMA_KEY = "UNKNOWN";

    @Test
    public void testSplitSchemaChangeStream() throws Exception {
        IncrementalSourceStreamFetcher fetcher = createFetcher();

        List<DataChangeEvent> inputEvents = new ArrayList<>();
        List<SourceRecords> records = new ArrayList<>();
        inputEvents.add(new DataChangeEvent(createDataEvent()));
        inputEvents.add(new DataChangeEvent(createDataEvent()));
        Iterator<SourceRecords> outputEvents = fetcher.splitSchemaChangeStream(inputEvents);
        outputEvents.forEachRemaining(records::add);

        Assertions.assertEquals(1, records.size());
        Assertions.assertEquals(2, records.get(0).getSourceRecordList().size());
        Assertions.assertTrue(
                SourceRecordUtils.isDataChangeRecord(records.get(0).getSourceRecordList().get(0)));
        Assertions.assertTrue(
                SourceRecordUtils.isDataChangeRecord(records.get(0).getSourceRecordList().get(1)));

        inputEvents = new ArrayList<>();
        records = new ArrayList<>();
        inputEvents.add(new DataChangeEvent(createSchemaChangeEvent()));
        inputEvents.add(new DataChangeEvent(createSchemaChangeEvent()));
        outputEvents = fetcher.splitSchemaChangeStream(inputEvents);
        outputEvents.forEachRemaining(records::add);

        Assertions.assertEquals(2, records.size());
        Assertions.assertEquals(1, records.get(0).getSourceRecordList().size());
        Assertions.assertTrue(
                WatermarkEvent.isSchemaChangeBeforeWatermarkEvent(
                        records.get(0).getSourceRecordList().get(0)));
        Assertions.assertEquals(3, records.get(1).getSourceRecordList().size());
        Assertions.assertTrue(
                SourceRecordUtils.isSchemaChangeEvent(records.get(1).getSourceRecordList().get(0)));
        Assertions.assertTrue(
                SourceRecordUtils.isSchemaChangeEvent(records.get(1).getSourceRecordList().get(1)));
        Assertions.assertTrue(
                WatermarkEvent.isSchemaChangeAfterWatermarkEvent(
                        records.get(1).getSourceRecordList().get(2)));

        inputEvents = new ArrayList<>();
        records = new ArrayList<>();
        inputEvents.add(new DataChangeEvent(createDataEvent()));
        inputEvents.add(new DataChangeEvent(createDataEvent()));
        inputEvents.add(new DataChangeEvent(createSchemaChangeEvent()));
        inputEvents.add(new DataChangeEvent(createSchemaChangeEvent()));
        inputEvents.add(new DataChangeEvent(createSchemaChangeUnknownEvent()));
        outputEvents = fetcher.splitSchemaChangeStream(inputEvents);
        outputEvents.forEachRemaining(records::add);

        Assertions.assertEquals(2, records.size());
        Assertions.assertEquals(3, records.get(0).getSourceRecordList().size());
        Assertions.assertEquals(3, records.get(1).getSourceRecordList().size());
        Assertions.assertTrue(
                SourceRecordUtils.isDataChangeRecord(records.get(0).getSourceRecordList().get(0)));
        Assertions.assertTrue(
                SourceRecordUtils.isDataChangeRecord(records.get(0).getSourceRecordList().get(1)));
        Assertions.assertTrue(
                WatermarkEvent.isSchemaChangeBeforeWatermarkEvent(
                        records.get(0).getSourceRecordList().get(2)));
        Assertions.assertTrue(
                SourceRecordUtils.isSchemaChangeEvent(records.get(1).getSourceRecordList().get(0)));
        Assertions.assertTrue(
                SourceRecordUtils.isSchemaChangeEvent(records.get(1).getSourceRecordList().get(1)));
        Assertions.assertTrue(
                WatermarkEvent.isSchemaChangeAfterWatermarkEvent(
                        records.get(1).getSourceRecordList().get(2)));

        inputEvents = new ArrayList<>();
        records = new ArrayList<>();
        inputEvents.add(new DataChangeEvent(createSchemaChangeEvent()));
        inputEvents.add(new DataChangeEvent(createSchemaChangeEvent()));
        inputEvents.add(new DataChangeEvent(createDataEvent()));
        inputEvents.add(new DataChangeEvent(createDataEvent()));
        inputEvents.add(new DataChangeEvent(createSchemaChangeUnknownEvent()));
        outputEvents = fetcher.splitSchemaChangeStream(inputEvents);
        outputEvents.forEachRemaining(records::add);

        Assertions.assertEquals(3, records.size());
        Assertions.assertEquals(1, records.get(0).getSourceRecordList().size());
        Assertions.assertEquals(3, records.get(1).getSourceRecordList().size());
        Assertions.assertEquals(2, records.get(2).getSourceRecordList().size());
        Assertions.assertTrue(
                WatermarkEvent.isSchemaChangeBeforeWatermarkEvent(
                        records.get(0).getSourceRecordList().get(0)));
        Assertions.assertTrue(
                SourceRecordUtils.isSchemaChangeEvent(records.get(1).getSourceRecordList().get(0)));
        Assertions.assertTrue(
                SourceRecordUtils.isSchemaChangeEvent(records.get(1).getSourceRecordList().get(1)));
        Assertions.assertTrue(
                WatermarkEvent.isSchemaChangeAfterWatermarkEvent(
                        records.get(1).getSourceRecordList().get(2)));
        Assertions.assertTrue(
                SourceRecordUtils.isDataChangeRecord(records.get(2).getSourceRecordList().get(0)));
        Assertions.assertTrue(
                SourceRecordUtils.isDataChangeRecord(records.get(2).getSourceRecordList().get(1)));

        inputEvents = new ArrayList<>();
        records = new ArrayList<>();
        inputEvents.add(new DataChangeEvent(createDataEvent()));
        inputEvents.add(new DataChangeEvent(createSchemaChangeEvent()));
        inputEvents.add(new DataChangeEvent(createSchemaChangeEvent()));
        inputEvents.add(new DataChangeEvent(createDataEvent()));
        outputEvents = fetcher.splitSchemaChangeStream(inputEvents);
        outputEvents.forEachRemaining(records::add);

        Assertions.assertEquals(3, records.size());
        Assertions.assertEquals(2, records.get(0).getSourceRecordList().size());
        Assertions.assertEquals(3, records.get(1).getSourceRecordList().size());
        Assertions.assertEquals(1, records.get(2).getSourceRecordList().size());
        Assertions.assertTrue(
                SourceRecordUtils.isDataChangeRecord(records.get(0).getSourceRecordList().get(0)));
        Assertions.assertTrue(
                WatermarkEvent.isSchemaChangeBeforeWatermarkEvent(
                        records.get(0).getSourceRecordList().get(1)));
        Assertions.assertTrue(
                SourceRecordUtils.isSchemaChangeEvent(records.get(1).getSourceRecordList().get(0)));
        Assertions.assertTrue(
                SourceRecordUtils.isSchemaChangeEvent(records.get(1).getSourceRecordList().get(1)));
        Assertions.assertTrue(
                WatermarkEvent.isSchemaChangeAfterWatermarkEvent(
                        records.get(1).getSourceRecordList().get(2)));
        Assertions.assertTrue(
                SourceRecordUtils.isDataChangeRecord(records.get(2).getSourceRecordList().get(0)));

        inputEvents = new ArrayList<>();
        records = new ArrayList<>();
        inputEvents.add(new DataChangeEvent(createDataEvent()));
        inputEvents.add(new DataChangeEvent(createSchemaChangeEvent()));
        inputEvents.add(new DataChangeEvent(createDataEvent()));
        inputEvents.add(new DataChangeEvent(createSchemaChangeEvent()));
        outputEvents = fetcher.splitSchemaChangeStream(inputEvents);
        outputEvents.forEachRemaining(records::add);

        Assertions.assertEquals(4, records.size());
        Assertions.assertEquals(2, records.get(0).getSourceRecordList().size());
        Assertions.assertEquals(2, records.get(1).getSourceRecordList().size());
        Assertions.assertEquals(2, records.get(2).getSourceRecordList().size());
        Assertions.assertEquals(2, records.get(3).getSourceRecordList().size());
        Assertions.assertTrue(
                SourceRecordUtils.isDataChangeRecord(records.get(0).getSourceRecordList().get(0)));
        Assertions.assertTrue(
                WatermarkEvent.isSchemaChangeBeforeWatermarkEvent(
                        records.get(0).getSourceRecordList().get(1)));
        Assertions.assertTrue(
                SourceRecordUtils.isSchemaChangeEvent(records.get(1).getSourceRecordList().get(0)));
        Assertions.assertTrue(
                WatermarkEvent.isSchemaChangeAfterWatermarkEvent(
                        records.get(1).getSourceRecordList().get(1)));
        Assertions.assertTrue(
                SourceRecordUtils.isDataChangeRecord(records.get(2).getSourceRecordList().get(0)));
        Assertions.assertTrue(
                WatermarkEvent.isSchemaChangeBeforeWatermarkEvent(
                        records.get(2).getSourceRecordList().get(1)));
        Assertions.assertTrue(
                SourceRecordUtils.isSchemaChangeEvent(records.get(3).getSourceRecordList().get(0)));
        Assertions.assertTrue(
                WatermarkEvent.isSchemaChangeAfterWatermarkEvent(
                        records.get(3).getSourceRecordList().get(1)));

        inputEvents = new ArrayList<>();
        records = new ArrayList<>();
        inputEvents.add(new DataChangeEvent(createHeartbeatEvent()));
        inputEvents.add(new DataChangeEvent(createDataEvent()));
        inputEvents.add(new DataChangeEvent(createSchemaChangeEvent()));
        inputEvents.add(new DataChangeEvent(createHeartbeatEvent()));
        inputEvents.add(new DataChangeEvent(createSchemaChangeEvent()));
        inputEvents.add(new DataChangeEvent(createDataEvent()));
        inputEvents.add(new DataChangeEvent(createDataEvent()));
        inputEvents.add(new DataChangeEvent(createSchemaChangeEvent()));
        inputEvents.add(new DataChangeEvent(createHeartbeatEvent()));
        inputEvents.add(new DataChangeEvent(createDataEvent()));
        inputEvents.add(new DataChangeEvent(createHeartbeatEvent()));
        inputEvents.add(new DataChangeEvent(createSchemaChangeEvent()));
        inputEvents.add(new DataChangeEvent(createSchemaChangeEvent()));
        inputEvents.add(new DataChangeEvent(createHeartbeatEvent()));
        inputEvents.add(new DataChangeEvent(createDataEvent()));
        inputEvents.add(new DataChangeEvent(createSchemaChangeEvent()));
        inputEvents.add(new DataChangeEvent(createDataEvent()));
        inputEvents.add(new DataChangeEvent(createHeartbeatEvent()));
        outputEvents = fetcher.splitSchemaChangeStream(inputEvents);
        outputEvents.forEachRemaining(records::add);

        Assertions.assertEquals(11, records.size());
        Assertions.assertEquals(3, records.get(0).getSourceRecordList().size());
        Assertions.assertTrue(
                SourceRecordUtils.isHeartbeatRecord(records.get(0).getSourceRecordList().get(0)));
        Assertions.assertTrue(
                SourceRecordUtils.isDataChangeRecord(records.get(0).getSourceRecordList().get(1)));
        Assertions.assertTrue(
                WatermarkEvent.isSchemaChangeBeforeWatermarkEvent(
                        records.get(0).getSourceRecordList().get(2)));
        Assertions.assertEquals(2, records.get(1).getSourceRecordList().size());
        Assertions.assertTrue(
                SourceRecordUtils.isSchemaChangeEvent(records.get(1).getSourceRecordList().get(0)));
        Assertions.assertTrue(
                WatermarkEvent.isSchemaChangeAfterWatermarkEvent(
                        records.get(1).getSourceRecordList().get(1)));
        Assertions.assertEquals(2, records.get(2).getSourceRecordList().size());
        Assertions.assertTrue(
                SourceRecordUtils.isHeartbeatRecord(records.get(2).getSourceRecordList().get(0)));
        Assertions.assertTrue(
                WatermarkEvent.isSchemaChangeBeforeWatermarkEvent(
                        records.get(2).getSourceRecordList().get(1)));
        Assertions.assertEquals(2, records.get(3).getSourceRecordList().size());
        Assertions.assertTrue(
                SourceRecordUtils.isSchemaChangeEvent(records.get(3).getSourceRecordList().get(0)));
        Assertions.assertTrue(
                WatermarkEvent.isSchemaChangeAfterWatermarkEvent(
                        records.get(3).getSourceRecordList().get(1)));
        Assertions.assertEquals(3, records.get(4).getSourceRecordList().size());
        Assertions.assertTrue(
                SourceRecordUtils.isDataChangeRecord(records.get(4).getSourceRecordList().get(0)));
        Assertions.assertTrue(
                SourceRecordUtils.isDataChangeRecord(records.get(4).getSourceRecordList().get(1)));
        Assertions.assertTrue(
                WatermarkEvent.isSchemaChangeBeforeWatermarkEvent(
                        records.get(4).getSourceRecordList().get(2)));
        Assertions.assertEquals(2, records.get(5).getSourceRecordList().size());
        Assertions.assertTrue(
                SourceRecordUtils.isSchemaChangeEvent(records.get(5).getSourceRecordList().get(0)));
        Assertions.assertTrue(
                WatermarkEvent.isSchemaChangeAfterWatermarkEvent(
                        records.get(5).getSourceRecordList().get(1)));
        Assertions.assertEquals(4, records.get(6).getSourceRecordList().size());
        Assertions.assertTrue(
                SourceRecordUtils.isHeartbeatRecord(records.get(6).getSourceRecordList().get(0)));
        Assertions.assertTrue(
                SourceRecordUtils.isDataChangeRecord(records.get(6).getSourceRecordList().get(1)));
        Assertions.assertTrue(
                SourceRecordUtils.isHeartbeatRecord(records.get(6).getSourceRecordList().get(2)));
        Assertions.assertTrue(
                WatermarkEvent.isSchemaChangeBeforeWatermarkEvent(
                        records.get(6).getSourceRecordList().get(3)));
        Assertions.assertEquals(3, records.get(7).getSourceRecordList().size());
        Assertions.assertTrue(
                SourceRecordUtils.isSchemaChangeEvent(records.get(7).getSourceRecordList().get(0)));
        Assertions.assertTrue(
                SourceRecordUtils.isSchemaChangeEvent(records.get(7).getSourceRecordList().get(1)));
        Assertions.assertTrue(
                WatermarkEvent.isSchemaChangeAfterWatermarkEvent(
                        records.get(7).getSourceRecordList().get(2)));
        Assertions.assertEquals(3, records.get(8).getSourceRecordList().size());
        Assertions.assertTrue(
                SourceRecordUtils.isHeartbeatRecord(records.get(8).getSourceRecordList().get(0)));
        Assertions.assertTrue(
                SourceRecordUtils.isDataChangeRecord(records.get(8).getSourceRecordList().get(1)));
        Assertions.assertTrue(
                WatermarkEvent.isSchemaChangeBeforeWatermarkEvent(
                        records.get(8).getSourceRecordList().get(2)));
        Assertions.assertEquals(2, records.get(9).getSourceRecordList().size());
        Assertions.assertTrue(
                SourceRecordUtils.isSchemaChangeEvent(records.get(9).getSourceRecordList().get(0)));
        Assertions.assertTrue(
                WatermarkEvent.isSchemaChangeAfterWatermarkEvent(
                        records.get(9).getSourceRecordList().get(1)));
        Assertions.assertEquals(2, records.get(10).getSourceRecordList().size());
        Assertions.assertTrue(
                SourceRecordUtils.isDataChangeRecord(records.get(10).getSourceRecordList().get(0)));
        Assertions.assertTrue(
                SourceRecordUtils.isHeartbeatRecord(records.get(10).getSourceRecordList().get(1)));
    }

    static SourceRecord createSchemaChangeEvent() {
        return createSchemaChangeEvent("SCHEMA_CHANGE_TOPIC");
    }

    static SourceRecord createSchemaChangeUnknownEvent() {
        return createSchemaChangeEvent(UNKNOWN_SCHEMA_KEY);
    }

    static SourceRecord createSchemaChangeEvent(String topic) {
        Schema keySchema =
                SchemaBuilder.struct().name("io.debezium.connector.mysql.SchemaChangeKey").build();
        Schema valueKeySchema =
                SchemaBuilder.struct()
                        .name("io.debezium.connector.mysql.Source")
                        .field(DEBEZIUM_CONNECTOR_KEY, Schema.STRING_SCHEMA)
                        .build();
        Struct valueValues = new Struct(valueKeySchema);
        valueValues.put(DEBEZIUM_CONNECTOR_KEY, "mysql");

        Schema valueSchema =
                SchemaBuilder.struct()
                        .field(Envelope.FieldName.SOURCE, valueKeySchema)
                        .name("")
                        .build();
        Struct value = new Struct(valueSchema);
        value.put(valueSchema.field(Envelope.FieldName.SOURCE), valueValues);
        SourceRecord record =
                new SourceRecord(
                        Collections.emptyMap(),
                        Collections.emptyMap(),
                        topic,
                        keySchema,
                        null,
                        valueSchema,
                        value);
        Assertions.assertTrue(SourceRecordUtils.isSchemaChangeEvent(record));
        return record;
    }

    static SourceRecord createDataEvent() {
        Schema valueSchema =
                SchemaBuilder.struct()
                        .field(Envelope.FieldName.OPERATION, Schema.STRING_SCHEMA)
                        .build();
        Struct value = new Struct(valueSchema);
        value.put(valueSchema.field(Envelope.FieldName.OPERATION), "c");
        SourceRecord record =
                new SourceRecord(
                        Collections.emptyMap(),
                        Collections.emptyMap(),
                        null,
                        null,
                        null,
                        valueSchema,
                        value);
        Assertions.assertTrue(SourceRecordUtils.isDataChangeRecord(record));
        return record;
    }

    static SourceRecord createDataEventWithSource() {
        Schema sourceSchema =
                SchemaBuilder.struct()
                        .name("io.debezium.connector.postgresql.Source")
                        .field("db", Schema.STRING_SCHEMA)
                        .field("schema", Schema.STRING_SCHEMA)
                        .field("table", Schema.STRING_SCHEMA)
                        .field(DEBEZIUM_CONNECTOR_KEY, Schema.STRING_SCHEMA)
                        .build();
        Struct sourceStruct = new Struct(sourceSchema);
        sourceStruct.put("db", "testdb");
        sourceStruct.put("schema", "public");
        sourceStruct.put("table", "test_table");
        sourceStruct.put(DEBEZIUM_CONNECTOR_KEY, "postgresql");

        Schema valueSchema =
                SchemaBuilder.struct()
                        .field(Envelope.FieldName.SOURCE, sourceSchema)
                        .field(Envelope.FieldName.OPERATION, Schema.STRING_SCHEMA)
                        .build();
        Struct value = new Struct(valueSchema);
        value.put(Envelope.FieldName.SOURCE, sourceStruct);
        value.put(Envelope.FieldName.OPERATION, "c");
        SourceRecord record =
                new SourceRecord(
                        Collections.emptyMap(),
                        Collections.emptyMap(),
                        "testdb.public.test_table",
                        null,
                        null,
                        valueSchema,
                        value);
        Assertions.assertTrue(SourceRecordUtils.isDataChangeRecord(record));
        return record;
    }

    static SourceRecord createHeartbeatEvent() throws InterruptedException {
        TestConnectorConfig testConnectorConfig = new TestConnectorConfig(dezConf, "test", 1000);
        HeartbeatFactory<TableId> heartbeatFactory =
                new HeartbeatFactory<>(
                        testConnectorConfig,
                        TopicSelector.defaultSelector(
                                testConnectorConfig, (id, prefix, delimiter) -> "test"),
                        SchemaNameAdjuster.create());
        Heartbeat heartbeat = heartbeatFactory.createHeartbeat();
        AtomicReference<SourceRecord> eventRef = new AtomicReference<>();
        heartbeat.forcedBeat(
                Collections.singletonMap("heartbeat", "heartbeat"),
                Collections.singletonMap("heartbeat", "heartbeat"),
                sourceRecord -> eventRef.set(sourceRecord));
        return eventRef.get();
    }

    @Test
    public void testPollSplitRecordsDrainsQueueBeforeBoundedCompletion() throws Exception {
        IncrementalSourceStreamFetcher fetcher = createFetcher();

        // A bounded incremental split: the stop offset is set and is not the
        // never-stop sentinel, so the split can finish.
        Offset stopOffset = mock(Offset.class);
        IncrementalSplit incrementalSplit =
                new IncrementalSplit(
                        "incremental-0",
                        Collections.emptyList(),
                        null,
                        stopOffset,
                        Collections.emptyList());

        // The fetch task has already finished (isRunning() == false), simulating the
        // bounded reader reaching the stop offset and stopping the binlog context.
        FetchTask<SourceSplitBase> fetchTask = mock(FetchTask.class);
        when(fetchTask.isRunning()).thenReturn(false);
        when(fetchTask.getSplit()).thenReturn(incrementalSplit);

        // The queue still holds one last batch that must be drained before completion.
        ChangeEventQueue<DataChangeEvent> queue = mock(ChangeEventQueue.class);
        when(queue.poll())
                .thenReturn(
                        Arrays.asList(
                                new DataChangeEvent(createDataEvent()),
                                new DataChangeEvent(createDataEvent())),
                        Collections.emptyList());

        setField(fetcher, "queue", queue);
        setField(fetcher, "streamFetchTask", fetchTask);
        setField(fetcher, "currentIncrementalSplit", incrementalSplit);
        setField(fetcher, "taskStarted", true);
        setField(fetcher, "executing", false);

        // First poll: the last queued batch must be returned, not null.
        Iterator<SourceRecords> first = fetcher.pollSplitRecords();
        Assertions.assertNotNull(first);
        Assertions.assertTrue(first.hasNext());
        SourceRecords records = first.next();
        Assertions.assertEquals(2, records.getSourceRecordList().size());

        // Second poll: the queue is drained, so the bounded split completion is
        // signaled by returning null.
        Assertions.assertNull(fetcher.pollSplitRecords());
    }

    @Test
    public void testPollSplitRecordsDoesNotReturnPrematureEofAfterFilteredBoundedBatch()
            throws Exception {
        TableId tableA = new TableId("testdb", "public", "table_a");
        RecordBoundaryTestOffset boundary400 = new RecordBoundaryTestOffset(400);
        IncrementalSplit incrementalSplit =
                new IncrementalSplit(
                        "incremental-0",
                        Collections.singletonList(tableA),
                        new RecordBoundaryTestOffset(100),
                        new RecordBoundaryTestOffset(600),
                        Collections.emptyList(),
                        null,
                        Collections.emptyMap(),
                        Collections.singletonMap(tableA, boundary400),
                        Collections.singletonMap(tableA, ""),
                        Collections.emptyMap());

        FetchTask.Context taskContext = recordBoundaryTaskContext(true);
        SchemaChangeResolver resolver = mock(SchemaChangeResolver.class);
        when(resolver.support(any())).thenReturn(true);
        IncrementalSourceStreamFetcher fetcher =
                new IncrementalSourceStreamFetcher(taskContext, 0, resolver);
        FetchTask<SourceSplitBase> fetchTask = mock(FetchTask.class);
        when(fetchTask.isRunning()).thenReturn(false);
        when(fetchTask.getSplit()).thenReturn(incrementalSplit);
        ChangeEventQueue<DataChangeEvent> queue = mock(ChangeEventQueue.class);
        when(queue.poll())
                .thenReturn(
                        Collections.singletonList(
                                new DataChangeEvent(createDataEventWithSource(tableA, 400))),
                        Collections.singletonList(
                                new DataChangeEvent(createDataEventWithSource(tableA, 500))),
                        Collections.emptyList());

        setField(fetcher, "queue", queue);
        setField(fetcher, "streamFetchTask", fetchTask);
        setField(fetcher, "currentIncrementalSplit", incrementalSplit);
        setField(fetcher, "taskStarted", true);
        setField(fetcher, "executing", false);
        java.lang.reflect.Method configureFilter =
                IncrementalSourceStreamFetcher.class.getDeclaredMethod("configureFilter");
        configureFilter.setAccessible(true);
        configureFilter.invoke(fetcher);

        try {
            // Batch 1 is non-empty in the queue, but A@400 is filtered out by the exclusive
            // boundary, yielding an empty iterator. Because the queue was not yet drained, poll
            // must NOT return null and drop Batch 2 (A@500).
            Iterator<SourceRecords> first = fetcher.pollSplitRecords();
            Assertions.assertNotNull(first);
            Assertions.assertFalse(first.hasNext());

            Iterator<SourceRecords> second = fetcher.pollSplitRecords();
            Assertions.assertNotNull(second);
            Assertions.assertTrue(second.hasNext());
            SourceRecords records = second.next();
            Assertions.assertEquals(1, records.getSourceRecordList().size());
            Assertions.assertEquals(
                    "500", records.getSourceRecordList().get(0).sourceOffset().get("pos"));

            Assertions.assertNull(fetcher.pollSplitRecords());
        } finally {
            fetcher.close();
        }
    }

    @Test
    public void testPollSplitRecordsDoesNotReturnEofWhenTaskFinishesDuringEmptyPoll()
            throws Exception {
        IncrementalSourceStreamFetcher fetcher = createFetcher();
        Offset stopOffset = mock(Offset.class);
        IncrementalSplit incrementalSplit =
                new IncrementalSplit(
                        "incremental-0",
                        Collections.emptyList(),
                        null,
                        stopOffset,
                        Collections.emptyList());

        AtomicBoolean running = new AtomicBoolean(true);
        FetchTask<SourceSplitBase> fetchTask = mock(FetchTask.class);
        when(fetchTask.isRunning()).thenAnswer(invocation -> running.get());
        when(fetchTask.getSplit()).thenReturn(incrementalSplit);

        // Simulate the background thread finishing and enqueuing its last batch right as the first
        // queue.poll() returns empty.
        ChangeEventQueue<DataChangeEvent> queue = mock(ChangeEventQueue.class);
        when(queue.poll())
                .thenAnswer(
                        invocation -> {
                            running.set(false);
                            setField(fetcher, "executing", false);
                            return Collections.emptyList();
                        })
                .thenReturn(
                        Collections.singletonList(new DataChangeEvent(createDataEvent())),
                        Collections.emptyList());

        setField(fetcher, "queue", queue);
        setField(fetcher, "streamFetchTask", fetchTask);
        setField(fetcher, "currentIncrementalSplit", incrementalSplit);
        setField(fetcher, "taskStarted", true);
        setField(fetcher, "executing", true);

        // Poll 1: task was NOT finished before poll -> must return empty iterator, NOT null!
        Iterator<SourceRecords> first = fetcher.pollSplitRecords();
        Assertions.assertNotNull(first);
        Assertions.assertFalse(first.hasNext());

        // Poll 2: drains the final batch enqueued just before task exit.
        Iterator<SourceRecords> second = fetcher.pollSplitRecords();
        Assertions.assertNotNull(second);
        Assertions.assertTrue(second.hasNext());
        Assertions.assertEquals(1, second.next().getSourceRecordList().size());

        // Poll 3: task was finished before poll and queue is now drained -> returns null.
        Assertions.assertNull(fetcher.pollSplitRecords());
    }

    @Test
    public void testPollSplitRecordsNormalStreamProcessesLastBatchWhenTaskStopsBeforeExecutorExits()
            throws Exception {
        IncrementalSourceStreamFetcher fetcher = createPlainFetcher();
        IncrementalSourceStreamFetcher spyFetcher = spy(fetcher);
        doReturn(true).when(spyFetcher).shouldEmit(any());

        Offset stopOffset = mock(Offset.class);
        IncrementalSplit incrementalSplit =
                new IncrementalSplit(
                        "incremental-0",
                        Collections.emptyList(),
                        null,
                        stopOffset,
                        Collections.emptyList());

        AtomicBoolean taskRunning = new AtomicBoolean(true);
        FetchTask<SourceSplitBase> fetchTask = mock(FetchTask.class);
        when(fetchTask.isRunning()).thenAnswer(invocation -> taskRunning.get());
        when(fetchTask.getSplit()).thenReturn(incrementalSplit);

        // Simulate the MySQL fetch task flipping taskRunning=false after enqueueing its last batch
        // while the executor lambda's finally block has not yet cleared executing=false.
        ChangeEventQueue<DataChangeEvent> queue = mock(ChangeEventQueue.class);
        when(queue.poll())
                .thenAnswer(
                        invocation -> {
                            taskRunning.set(false);
                            return Collections.singletonList(
                                    new DataChangeEvent(createDataEvent()));
                        })
                .thenReturn(Collections.emptyList());

        setField(spyFetcher, "queue", queue);
        setField(spyFetcher, "streamFetchTask", fetchTask);
        setField(spyFetcher, "currentIncrementalSplit", incrementalSplit);
        setField(spyFetcher, "taskStarted", true);
        setField(spyFetcher, "executing", true);

        // Poll 1: the already-dequeued batch MUST be emitted even though taskRunning is now false
        // and executing is still true.
        Iterator<SourceRecords> first = spyFetcher.pollSplitRecords();
        Assertions.assertNotNull(first);
        Assertions.assertTrue(first.hasNext());
        Assertions.assertEquals(1, first.next().getSourceRecordList().size());

        // Once the executor finishes and queue is drained, the next poll returns null (EOF).
        setField(spyFetcher, "executing", false);
        Assertions.assertNull(spyFetcher.pollSplitRecords());
    }

    @Test
    public void testNeverStopSentinelIsNotSignaledAsBoundedCompletion() throws Exception {
        IncrementalSourceStreamFetcher fetcher = createFetcher();

        // A real never-stop sentinel offset (e.g. LsnOffset.NO_STOPPING_OFFSET or
        // RedoLogOffset.NO_STOPPING_OFFSET) reports isNeverStop() == true. The fetch task
        // has finished without an error, but the split must NOT be marked completed: an
        // unbounded connector must never be turned into a bounded one by the shared reader.
        Offset stopOffset = mock(Offset.class);
        when(stopOffset.isNeverStop()).thenReturn(true);
        IncrementalSplit incrementalSplit =
                new IncrementalSplit(
                        "incremental-0",
                        Collections.emptyList(),
                        null,
                        stopOffset,
                        Collections.emptyList());

        FetchTask<SourceSplitBase> fetchTask = mock(FetchTask.class);
        when(fetchTask.isRunning()).thenReturn(false);
        when(fetchTask.getSplit()).thenReturn(incrementalSplit);

        ChangeEventQueue<DataChangeEvent> queue = mock(ChangeEventQueue.class);
        when(queue.poll()).thenReturn(Collections.emptyList());

        setField(fetcher, "queue", queue);
        setField(fetcher, "streamFetchTask", fetchTask);
        setField(fetcher, "currentIncrementalSplit", incrementalSplit);
        setField(fetcher, "taskStarted", true);
        setField(fetcher, "executing", false);

        // Even though the task is finished, an unbounded sentinel must not cause a
        // bounded-completion signal (null); an empty iterator is returned instead.
        Iterator<SourceRecords> result = fetcher.pollSplitRecords();
        Assertions.assertNotNull(result);
        Assertions.assertFalse(result.hasNext());
    }

    private static void setField(Object target, String fieldName, Object value) throws Exception {
        Field field = IncrementalSourceStreamFetcher.class.getDeclaredField(fieldName);
        field.setAccessible(true);
        field.set(target, value);
    }

    static IncrementalSourceStreamFetcher createFetcher() {
        SchemaChangeResolver schemaChangeResolver = mock(SchemaChangeResolver.class);
        when(schemaChangeResolver.support(any()))
                .thenAnswer(
                        (Answer<Boolean>)
                                invocationOnMock -> {
                                    SourceRecord record = invocationOnMock.getArgument(0);
                                    return record.topic() == null
                                            || !record.topic().equalsIgnoreCase(UNKNOWN_SCHEMA_KEY);
                                });
        IncrementalSourceStreamFetcher fetcher =
                new IncrementalSourceStreamFetcher(null, 0, schemaChangeResolver);
        IncrementalSourceStreamFetcher spy = spy(fetcher);
        doReturn(true).when(spy).shouldEmit(any());
        return spy;
    }

    static IncrementalSourceStreamFetcher createPlainFetcher() {
        return new IncrementalSourceStreamFetcher(null, 0, null);
    }

    @Test
    public void testShouldEmitAtOrAfterWatermark() throws Exception {
        IncrementalSourceStreamFetcher fetcher = createPlainFetcher();

        FetchTask.Context taskContext = mock(FetchTask.Context.class);
        when(taskContext.isDataChangeRecord(any())).thenReturn(true);
        when(taskContext.isExactlyOnce()).thenReturn(false);

        Offset splitStartWatermark = mock(Offset.class);
        Offset position = mock(Offset.class);
        when(position.isAtOrAfter(splitStartWatermark)).thenReturn(true);
        when(taskContext.getStreamOffset(any())).thenReturn(position);

        setField(fetcher, "taskContext", taskContext);
        setField(fetcher, "splitStartWatermark", splitStartWatermark);

        SourceRecord record = createDataEventWithSource();
        Assertions.assertTrue(fetcher.shouldEmit(record));
    }

    @Test
    public void testShouldEmitBeforeWatermarkFiltered() throws Exception {
        IncrementalSourceStreamFetcher fetcher = createPlainFetcher();

        FetchTask.Context taskContext = mock(FetchTask.Context.class);
        when(taskContext.isDataChangeRecord(any())).thenReturn(true);
        when(taskContext.isExactlyOnce()).thenReturn(false);

        Offset splitStartWatermark = mock(Offset.class);
        Offset position = mock(Offset.class);
        when(position.isAtOrAfter(splitStartWatermark)).thenReturn(false);
        when(taskContext.getStreamOffset(any())).thenReturn(position);

        setField(fetcher, "taskContext", taskContext);
        setField(fetcher, "splitStartWatermark", splitStartWatermark);

        SourceRecord record = createDataEventWithSource();
        Assertions.assertFalse(fetcher.shouldEmit(record));
    }

    @Test
    public void testShouldEmitRestoredTableChangesWhileAddedTableIsSnapshotting() {
        // Restored after a savepoint that captured old_table, with new_table added to the
        // configuration: the re-created split only carries snapshot info for new_table.
        TableId oldTable = new TableId("testdb", "public", "old_table");
        TableId newTable = new TableId("testdb", "public", "new_table");
        IncrementalSplit split =
                new IncrementalSplit(
                        "incremental-split-0",
                        Arrays.asList(oldTable, newTable),
                        new TestOffset(100),
                        null,
                        Collections.singletonList(completedSnapshotSplitInfo(newTable, 140, 150)));

        IncrementalSourceStreamFetcher fetcher = submitExactlyOnceTask(split);
        try {
            Assertions.assertTrue(
                    fetcher.shouldEmit(createDataEventWithSource(oldTable, 120)),
                    "change of the restored table between its checkpoint offset and the added table's high watermark was dropped");
            Assertions.assertTrue(fetcher.shouldEmit(createDataEventWithSource(oldTable, 160)));
            Assertions.assertFalse(fetcher.shouldEmit(createDataEventWithSource(newTable, 120)));
            Assertions.assertTrue(fetcher.shouldEmit(createDataEventWithSource(newTable, 160)));
        } finally {
            fetcher.close();
        }
    }

    @Test
    public void testShouldEmitRegroupedRestoredTablesFromTheirOwnOffsets() {
        // With incremental.parallelism > 1, table1 and table2 were read by different splits and
        // checkpointed at 100 and 200. After the restore they share one split that starts at 100.
        TableId table1 = new TableId("testdb", "public", "table1");
        TableId table2 = new TableId("testdb", "public", "table2");
        TableId newTable = new TableId("testdb", "public", "new_table");
        IncrementalSplit split =
                new IncrementalSplit(
                        "incremental-split-0",
                        Arrays.asList(table1, table2, newTable),
                        new TestOffset(100),
                        null,
                        Collections.singletonList(completedSnapshotSplitInfo(newTable, 140, 150)),
                        null,
                        Collections.emptyMap(),
                        Collections.singletonMap(table2, new TestOffset(200)));

        IncrementalSourceStreamFetcher fetcher = submitTask(exactlyOnceTaskContext(), split);
        try {
            Assertions.assertTrue(fetcher.shouldEmit(createDataEventWithSource(table1, 120)));
            Assertions.assertFalse(
                    fetcher.shouldEmit(createDataEventWithSource(table2, 150)),
                    "change of table2 already emitted before the checkpoint was emitted again");
            Assertions.assertFalse(fetcher.shouldEmit(createDataEventWithSource(table2, 199)));
            Assertions.assertTrue(fetcher.shouldEmit(createDataEventWithSource(table2, 200)));
            Assertions.assertTrue(fetcher.shouldEmit(createDataEventWithSource(table2, 250)));
            Assertions.assertFalse(fetcher.shouldEmit(createDataEventWithSource(newTable, 120)));
            Assertions.assertTrue(fetcher.shouldEmit(createDataEventWithSource(newTable, 160)));
        } finally {
            fetcher.close();
        }
    }

    @Test
    public void testShouldRespectRestoredTableStartupOffsetWhenNotExactlyOnce() {
        TableId restoredTable = new TableId("testdb", "public", "restored_table");
        TableId addedTable = new TableId("testdb", "public", "added_table");
        IncrementalSplit split =
                new IncrementalSplit(
                        "incremental-split-0",
                        Arrays.asList(restoredTable, addedTable),
                        new TestOffset(100),
                        null,
                        Collections.emptyList(),
                        null,
                        Collections.emptyMap(),
                        Collections.singletonMap(restoredTable, new TestOffset(200)));
        FetchTask.Context taskContext = exactlyOnceTaskContext();
        when(taskContext.isExactlyOnce()).thenReturn(false);

        IncrementalSourceStreamFetcher fetcher = submitTask(taskContext, split);
        try {
            Assertions.assertFalse(
                    fetcher.shouldEmit(createDataEventWithSource(restoredTable, 150)));
            Assertions.assertFalse(
                    fetcher.shouldEmit(createDataEventWithSource(restoredTable, 199)));
            Assertions.assertTrue(
                    fetcher.shouldEmit(createDataEventWithSource(restoredTable, 200)));
            Assertions.assertFalse(fetcher.shouldEmit(createDataEventWithSource(addedTable, 99)));
            Assertions.assertTrue(fetcher.shouldEmit(createDataEventWithSource(addedTable, 100)));
            Assertions.assertTrue(fetcher.shouldEmit(createDataEventWithSource(addedTable, 150)));
        } finally {
            fetcher.close();
        }
    }

    @Test
    public void testShouldNotEmitSnapshotRangeChangesBeforeRestoredTableOffset() {
        // The table was checkpointed at 200 before its split entered the pure incremental phase,
        // and is regrouped into a split that starts earlier.
        TableId table = new TableId("testdb", "public", "table1");
        IncrementalSplit split =
                new IncrementalSplit(
                        "incremental-split-0",
                        Collections.singletonList(table),
                        new TestOffset(100),
                        null,
                        Collections.singletonList(completedSnapshotSplitInfo(table, 140, 150)),
                        null,
                        Collections.emptyMap(),
                        Collections.singletonMap(table, new TestOffset(200)));
        FetchTask.Context taskContext = exactlyOnceTaskContext();
        when(taskContext.isRecordBetween(any(), any(), any())).thenReturn(true);

        IncrementalSourceStreamFetcher fetcher = submitTask(taskContext, split);
        try {
            Assertions.assertFalse(fetcher.shouldEmit(createDataEventWithSource(table, 170)));
            Assertions.assertTrue(fetcher.shouldEmit(createDataEventWithSource(table, 200)));
        } finally {
            fetcher.close();
        }
    }

    @Test
    public void testShouldEmitSkipsOffsetLookupOnceTableIsInPureBinlogPhase() {
        // A table that passed the snapshot high watermark keeps every change record, so its binlog
        // offset is not needed anymore. Building it per record would allocate an offset map with
        // its string values only to discard it, which is the steady state of a running incremental
        // read.
        TableId table = new TableId("testdb", "public", "table1");
        IncrementalSplit split =
                new IncrementalSplit(
                        "incremental-split-0",
                        Collections.singletonList(table),
                        new TestOffset(100),
                        null,
                        Collections.emptyList());
        FetchTask.Context taskContext = exactlyOnceTaskContext();
        IncrementalSourceStreamFetcher fetcher = submitTask(taskContext, split);
        try {
            // Reaching the high watermark moves the table into the pure binlog phase.
            Assertions.assertTrue(fetcher.shouldEmit(createDataEventWithSource(table, 100)));

            clearInvocations(taskContext);
            Assertions.assertTrue(fetcher.shouldEmit(createDataEventWithSource(table, 120)));
            verify(taskContext, never()).getStreamOffset(any());
        } finally {
            fetcher.close();
        }
    }

    @Test
    public void testShouldEmitAppliesTheSplitRangeFilterOfEveryFinishedSplit() {
        // Two finished snapshot splits of one table: [null, 10) with high watermark 100 and
        // [10, null) with high watermark 200. The table only enters the pure binlog phase at 200,
        // so every record before that has to reach the bounded range filter of the finished
        // splits. A test that only observes the offset comparison cannot tell whether the range
        // filter was consulted at all.
        TableId table = new TableId("testdb", "public", "table1");
        IncrementalSplit split =
                new IncrementalSplit(
                        "incremental-split-0",
                        Collections.singletonList(table),
                        new TestOffset(0),
                        null,
                        Arrays.asList(
                                completedSnapshotSplitInfo(
                                        table, "table1:0", null, new Object[] {10L}, 100),
                                completedSnapshotSplitInfo(
                                        table, "table1:1", new Object[] {10L}, null, 200)));

        IncrementalSourceStreamFetcher fetcher = submitTask(splitRangeTaskContext(), split);
        try {
            // Before the first high watermark: the range filter matches split 0, but the record is
            // not after its high watermark yet, so it stays filtered.
            Assertions.assertFalse(
                    fetcher.shouldEmit(createDataEventWithKey(table, 50, 9L)),
                    "a record before the high watermark of its own split must stay filtered");

            // Between the two high watermarks: the key selects the split, and only the split whose
            // range contains the key and whose high watermark is already passed emits it.
            Assertions.assertTrue(
                    fetcher.shouldEmit(createDataEventWithKey(table, 150, 9L)),
                    "key 9 belongs to [null, 10) whose high watermark 100 is already passed");
            Assertions.assertFalse(
                    fetcher.shouldEmit(createDataEventWithKey(table, 150, 10L)),
                    "key 10 belongs to [10, null) whose high watermark 200 is not passed yet");

            // At the max high watermark the table enters the pure binlog phase and keeps every
            // change record regardless of the split range.
            Assertions.assertTrue(fetcher.shouldEmit(createDataEventWithKey(table, 200, 10L)));
        } finally {
            fetcher.close();
        }
    }

    @Test
    public void testEmittedRecordBoundaryIsExclusiveWhileInitialStartupRemainsInclusive() {
        TableId emittedTableA = new TableId("testdb", "public", "table_a");
        TableId emittedTableB = new TableId("testdb", "public", "table_b");
        TableId initialTableC = new TableId("testdb", "public", "table_c");
        Map<TableId, Offset> tableOffsets = new HashMap<>();
        tableOffsets.put(emittedTableA, new RecordBoundaryTestOffset(400));
        tableOffsets.put(initialTableC, new RecordBoundaryTestOffset(400));
        Map<TableId, String> emittedTxIds = new HashMap<>();
        emittedTxIds.put(emittedTableA, "");
        emittedTxIds.put(emittedTableB, "");
        IncrementalSplit split =
                new IncrementalSplit(
                        "incremental-split-0",
                        Arrays.asList(emittedTableA, emittedTableB, initialTableC),
                        new RecordBoundaryTestOffset(100),
                        null,
                        Collections.emptyList(),
                        null,
                        Collections.emptyMap(),
                        tableOffsets,
                        emittedTxIds,
                        Collections.emptyMap());

        for (boolean exactlyOnce : new boolean[] {true, false}) {
            FetchTask.Context taskContext = recordBoundaryTaskContext(exactlyOnce);
            IncrementalSourceStreamFetcher fetcher = submitTask(taskContext, split);
            try {
                // Table A: emitted checkpoint boundary 400 -> strictly > 400.
                Assertions.assertFalse(
                        fetcher.shouldEmit(createDataEventWithSource(emittedTableA, 399)));
                Assertions.assertFalse(
                        fetcher.shouldEmit(createDataEventWithSource(emittedTableA, 400)));
                Assertions.assertTrue(
                        fetcher.shouldEmit(createDataEventWithSource(emittedTableA, 401)));

                // Table B: emitted checkpoint boundary 100 (shared startupOffset) -> strictly >
                // 100.
                Assertions.assertFalse(
                        fetcher.shouldEmit(createDataEventWithSource(emittedTableB, 100)));
                Assertions.assertTrue(
                        fetcher.shouldEmit(createDataEventWithSource(emittedTableB, 101)));

                // Table C: unconsumed specific(400) without emitted provenance -> stays >= 400.
                Assertions.assertFalse(
                        fetcher.shouldEmit(createDataEventWithSource(initialTableC, 399)));
                Assertions.assertTrue(
                        fetcher.shouldEmit(createDataEventWithSource(initialTableC, 400)));
                Assertions.assertTrue(
                        fetcher.shouldEmit(createDataEventWithSource(initialTableC, 401)));

                // Pure binlog phase cache still avoids offset lookups once strictly past C.
                if (exactlyOnce) {
                    clearInvocations(taskContext);
                    Assertions.assertTrue(
                            fetcher.shouldEmit(createDataEventWithSource(emittedTableA, 402)));
                    verify(taskContext, never()).getStreamOffset(any());
                }
            } finally {
                fetcher.close();
            }
        }
    }

    @Test
    public void testEmittedRecordBoundaryHonorsSnapshotHighWatermarkCombinations() {
        TableId hLessThanC = new TableId("testdb", "public", "t_h_lt_c");
        TableId hEqualsC = new TableId("testdb", "public", "t_h_eq_c");
        TableId hGreaterThanC = new TableId("testdb", "public", "t_h_gt_c");
        Map<TableId, Offset> tableOffsets = new HashMap<>();
        tableOffsets.put(hLessThanC, new RecordBoundaryTestOffset(400));
        tableOffsets.put(hEqualsC, new RecordBoundaryTestOffset(400));
        tableOffsets.put(hGreaterThanC, new RecordBoundaryTestOffset(400));
        Map<TableId, String> emittedTxIds = new HashMap<>();
        emittedTxIds.put(hLessThanC, "");
        emittedTxIds.put(hEqualsC, "");
        emittedTxIds.put(hGreaterThanC, "");
        IncrementalSplit split =
                new IncrementalSplit(
                        "incremental-split-0",
                        Arrays.asList(hLessThanC, hEqualsC, hGreaterThanC),
                        new RecordBoundaryTestOffset(100),
                        null,
                        Arrays.asList(
                                completedSnapshotSplitInfo(
                                        hLessThanC,
                                        "t1:0",
                                        null,
                                        null,
                                        new RecordBoundaryTestOffset(150)),
                                completedSnapshotSplitInfo(
                                        hEqualsC,
                                        "t2:0",
                                        null,
                                        null,
                                        new RecordBoundaryTestOffset(400)),
                                completedSnapshotSplitInfo(
                                        hGreaterThanC,
                                        "t3:0",
                                        null,
                                        new Object[] {10L},
                                        new RecordBoundaryTestOffset(420)),
                                completedSnapshotSplitInfo(
                                        hGreaterThanC,
                                        "t3:1",
                                        new Object[] {10L},
                                        null,
                                        new RecordBoundaryTestOffset(500))),
                        null,
                        Collections.emptyMap(),
                        tableOffsets,
                        emittedTxIds,
                        Collections.emptyMap());

        FetchTask.Context taskContext = recordBoundaryTaskContext(true);
        when(taskContext.isRecordBetween(any(), any(), any()))
                .thenAnswer(
                        invocation -> {
                            SourceRecord record = invocation.getArgument(0);
                            Object[] splitStart = invocation.getArgument(1);
                            Object[] splitEnd = invocation.getArgument(2);
                            return SourceRecordUtils.splitKeyRangeContains(
                                    SourceRecordUtils.getSplitKey(record, "id"),
                                    splitStart,
                                    splitEnd);
                        });
        IncrementalSourceStreamFetcher fetcher = submitTask(taskContext, split);
        try {
            // H (150) < C (400): 400 blocked, 401 emitted & enters pure phase.
            Assertions.assertFalse(fetcher.shouldEmit(createDataEventWithSource(hLessThanC, 400)));
            Assertions.assertTrue(fetcher.shouldEmit(createDataEventWithSource(hLessThanC, 401)));

            // H (400) == C (400): 400 blocked, 401 emitted & enters pure phase.
            Assertions.assertFalse(fetcher.shouldEmit(createDataEventWithSource(hEqualsC, 400)));
            Assertions.assertTrue(fetcher.shouldEmit(createDataEventWithSource(hEqualsC, 401)));

            // H (500) > C (400): 400 blocked, 450 checked per split range, 500 enters pure phase.
            Assertions.assertFalse(
                    fetcher.shouldEmit(createDataEventWithKey(hGreaterThanC, 400, 5L)));
            Assertions.assertTrue(
                    fetcher.shouldEmit(createDataEventWithKey(hGreaterThanC, 450, 5L)));
            Assertions.assertFalse(
                    fetcher.shouldEmit(createDataEventWithKey(hGreaterThanC, 450, 15L)));
            Assertions.assertTrue(
                    fetcher.shouldEmit(createDataEventWithKey(hGreaterThanC, 500, 15L)));
        } finally {
            fetcher.close();
        }
    }

    @Test
    public void testSharedOffsetDialectRemainsInclusiveEvenWhenMarkedEmitted() {
        // Simulates dialects like Oracle SCN where multiple records share the same offset
        // (supportsRecordBoundary() == false).
        TableId table = new TableId("testdb", "public", "oracle_table");
        IncrementalSplit split =
                new IncrementalSplit(
                        "incremental-split-0",
                        Collections.singletonList(table),
                        new TestOffset(100),
                        null,
                        Collections.emptyList(),
                        null,
                        Collections.emptyMap(),
                        Collections.singletonMap(table, new TestOffset(400)),
                        Collections.singletonMap(table, ""),
                        Collections.emptyMap());
        IncrementalSourceStreamFetcher fetcher = submitTask(exactlyOnceTaskContext(), split);
        try {
            Assertions.assertFalse(fetcher.shouldEmit(createDataEventWithSource(table, 399)));
            Assertions.assertTrue(fetcher.shouldEmit(createDataEventWithSource(table, 400)));
            Assertions.assertTrue(fetcher.shouldEmit(createDataEventWithSource(table, 400)));
        } finally {
            fetcher.close();
        }
    }

    @Test
    public void testUnprovenEmittedBoundaryPreservesRecordsWithoutEnteringPurePhase() {
        TableId table = new TableId("testdb", "public", "unproven_table");
        IncrementalSplit split =
                new IncrementalSplit(
                        "incremental-split-0",
                        Collections.singletonList(table),
                        new UnprovenRecordBoundaryOffset(100),
                        null,
                        Collections.emptyList(),
                        null,
                        Collections.emptyMap(),
                        Collections.singletonMap(table, new UnprovenRecordBoundaryOffset(400)),
                        Collections.singletonMap(table, "tx-400"),
                        Collections.emptyMap());

        for (boolean exactlyOnce : new boolean[] {true, false}) {
            FetchTask.Context taskContext = mock(FetchTask.Context.class);
            when(taskContext.isExactlyOnce()).thenReturn(exactlyOnce);
            when(taskContext.isDataChangeRecord(any())).thenReturn(true);
            when(taskContext.getStreamOffset(any()))
                    .thenAnswer(
                            invocation -> {
                                SourceRecord record = invocation.getArgument(0);
                                return new UnprovenRecordBoundaryOffset(
                                        Long.parseLong((String) record.sourceOffset().get("pos")));
                            });
            IncrementalSourceStreamFetcher fetcher = submitTask(taskContext, split);
            try {
                // Even though coarse compareTo orders 200 < 400, Optional.empty() must NOT fall
                // back to compareTo and drop the record, and must NOT cache table in
                // pureBinlogPhaseTables.
                Assertions.assertTrue(fetcher.shouldEmit(createDataEventWithSource(table, 200)));
                clearInvocations(taskContext);
                Assertions.assertTrue(fetcher.shouldEmit(createDataEventWithSource(table, 201)));
                verify(taskContext).getStreamOffset(any());
            } finally {
                fetcher.close();
            }
        }
    }

    private static FetchTask.Context splitRangeTaskContext() {
        FetchTask.Context taskContext = exactlyOnceTaskContext();
        // The real bounded-range check of the connector, so the test observes the production
        // split key resolution and range comparison instead of a stubbed verdict.
        when(taskContext.isRecordBetween(any(), any(), any()))
                .thenAnswer(
                        invocation -> {
                            SourceRecord record = invocation.getArgument(0);
                            Object[] splitStart = invocation.getArgument(1);
                            Object[] splitEnd = invocation.getArgument(2);
                            return SourceRecordUtils.splitKeyRangeContains(
                                    SourceRecordUtils.getSplitKey(record, "id"),
                                    splitStart,
                                    splitEnd);
                        });
        return taskContext;
    }

    private static IncrementalSourceStreamFetcher submitExactlyOnceTask(IncrementalSplit split) {
        return submitTask(exactlyOnceTaskContext(), split);
    }

    private static FetchTask.Context recordBoundaryTaskContext(boolean exactlyOnce) {
        FetchTask.Context taskContext = mock(FetchTask.Context.class);
        when(taskContext.isExactlyOnce()).thenReturn(exactlyOnce);
        when(taskContext.isDataChangeRecord(any())).thenReturn(true);
        when(taskContext.getStreamOffset(any()))
                .thenAnswer(
                        invocation -> {
                            SourceRecord record = invocation.getArgument(0);
                            return new RecordBoundaryTestOffset(
                                    Long.parseLong((String) record.sourceOffset().get("pos")));
                        });
        return taskContext;
    }

    private static CompletedSnapshotSplitInfo completedSnapshotSplitInfo(
            TableId tableId,
            String splitId,
            Object[] splitStart,
            Object[] splitEnd,
            Offset highWatermark) {
        return new CompletedSnapshotSplitInfo(
                splitId,
                tableId,
                null,
                splitStart,
                splitEnd,
                new SnapshotSplitWatermark(
                        splitId, new RecordBoundaryTestOffset(0), highWatermark));
    }

    private static FetchTask.Context exactlyOnceTaskContext() {
        FetchTask.Context taskContext = mock(FetchTask.Context.class);
        when(taskContext.isExactlyOnce()).thenReturn(true);
        when(taskContext.isDataChangeRecord(any())).thenReturn(true);
        when(taskContext.getStreamOffset(any()))
                .thenAnswer(
                        invocation -> {
                            SourceRecord record = invocation.getArgument(0);
                            return new TestOffset(
                                    Long.parseLong((String) record.sourceOffset().get("pos")));
                        });
        return taskContext;
    }

    private static IncrementalSourceStreamFetcher submitTask(
            FetchTask.Context taskContext, IncrementalSplit split) {
        FetchTask<SourceSplitBase> fetchTask = mock(FetchTask.class);
        when(fetchTask.getSplit()).thenReturn(split);

        IncrementalSourceStreamFetcher fetcher =
                new IncrementalSourceStreamFetcher(taskContext, 0, null);
        fetcher.submitTask(fetchTask);
        return fetcher;
    }

    private static CompletedSnapshotSplitInfo completedSnapshotSplitInfo(
            TableId tableId, long lowWatermark, long highWatermark) {
        String splitId = tableId + ":0";
        return new CompletedSnapshotSplitInfo(
                splitId,
                tableId,
                null,
                null,
                null,
                new SnapshotSplitWatermark(
                        splitId, new TestOffset(lowWatermark), new TestOffset(highWatermark)));
    }

    private static CompletedSnapshotSplitInfo completedSnapshotSplitInfo(
            TableId tableId,
            String splitId,
            Object[] splitStart,
            Object[] splitEnd,
            long highWatermark) {
        return new CompletedSnapshotSplitInfo(
                splitId,
                tableId,
                null,
                splitStart,
                splitEnd,
                new SnapshotSplitWatermark(
                        splitId, new TestOffset(0), new TestOffset(highWatermark)));
    }

    static SourceRecord createDataEventWithKey(TableId tableId, long position, long key) {
        SourceRecord record = createDataEventWithSource(tableId, position);
        Schema keySchema = SchemaBuilder.struct().field("id", Schema.INT64_SCHEMA).build();
        return new SourceRecord(
                record.sourcePartition(),
                record.sourceOffset(),
                record.topic(),
                keySchema,
                new Struct(keySchema).put("id", key),
                record.valueSchema(),
                record.value());
    }

    static SourceRecord createDataEventWithSource(TableId tableId, long position) {
        Schema sourceSchema =
                SchemaBuilder.struct()
                        .name("io.debezium.connector.postgresql.Source")
                        .field("db", Schema.STRING_SCHEMA)
                        .field("schema", Schema.STRING_SCHEMA)
                        .field("table", Schema.STRING_SCHEMA)
                        .field(DEBEZIUM_CONNECTOR_KEY, Schema.STRING_SCHEMA)
                        .build();
        Struct sourceStruct = new Struct(sourceSchema);
        sourceStruct.put("db", tableId.catalog());
        sourceStruct.put("schema", tableId.schema());
        sourceStruct.put("table", tableId.table());
        sourceStruct.put(DEBEZIUM_CONNECTOR_KEY, "postgresql");

        Schema valueSchema =
                SchemaBuilder.struct()
                        .field(Envelope.FieldName.SOURCE, sourceSchema)
                        .field(Envelope.FieldName.OPERATION, Schema.STRING_SCHEMA)
                        .build();
        Struct value = new Struct(valueSchema);
        value.put(Envelope.FieldName.SOURCE, sourceStruct);
        value.put(Envelope.FieldName.OPERATION, "u");
        return new SourceRecord(
                Collections.emptyMap(),
                Collections.singletonMap("pos", String.valueOf(position)),
                tableId.toString(),
                null,
                null,
                valueSchema,
                value);
    }

    static class TestOffset extends Offset {
        private static final long serialVersionUID = 1L;

        protected final long position;

        TestOffset(long position) {
            this.position = position;
            this.offset = Collections.singletonMap("pos", String.valueOf(position));
        }

        @Override
        public int compareTo(Offset o) {
            return Long.compare(position, ((TestOffset) o).position);
        }
    }

    static class RecordBoundaryTestOffset extends TestOffset {
        private static final long serialVersionUID = 1L;

        RecordBoundaryTestOffset(long position) {
            super(position);
        }

        @Override
        public boolean supportsRecordBoundary() {
            return true;
        }

        @Override
        public Optional<Boolean> isAtOrBeforeEmittedRecord(
                String currentRecordTxId, Offset emittedBoundary, String emittedBoundaryTxId) {
            if (emittedBoundary instanceof RecordBoundaryTestOffset) {
                return Optional.of(
                        this.position <= ((RecordBoundaryTestOffset) emittedBoundary).position);
            }
            return Optional.empty();
        }
    }

    static class UnprovenRecordBoundaryOffset extends TestOffset {
        private static final long serialVersionUID = 1L;

        UnprovenRecordBoundaryOffset(long position) {
            super(position);
        }

        @Override
        public boolean supportsRecordBoundary() {
            return true;
        }

        @Override
        public Optional<Boolean> isAtOrBeforeEmittedRecord(
                String currentRecordTxId, Offset emittedBoundary, String emittedBoundaryTxId) {
            return Optional.empty();
        }
    }

    public static class TestConnectorConfig extends CommonConnectorConfig {

        protected TestConnectorConfig(
                Configuration config, String logicalName, int defaultSnapshotFetchSize) {
            super(config, logicalName, defaultSnapshotFetchSize);
        }

        @Override
        public String getContextName() {
            return null;
        }

        @Override
        public String getConnectorName() {
            return null;
        }

        @Override
        protected SourceInfoStructMaker<?> getSourceInfoStructMaker(Version version) {
            return null;
        }
    }
}
