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

package org.apache.seatunnel.core.starter.flink.execution;

import org.apache.seatunnel.shade.com.typesafe.config.Config;
import org.apache.seatunnel.shade.com.typesafe.config.ConfigFactory;

import org.apache.seatunnel.api.common.JobContext;
import org.apache.seatunnel.api.configuration.ReadonlyConfig;
import org.apache.seatunnel.api.table.catalog.CatalogTable;
import org.apache.seatunnel.api.table.catalog.PhysicalColumn;
import org.apache.seatunnel.api.table.catalog.PrimaryKey;
import org.apache.seatunnel.api.table.catalog.TableIdentifier;
import org.apache.seatunnel.api.table.catalog.TableSchema;
import org.apache.seatunnel.api.table.schema.event.AlterTableAddColumnEvent;
import org.apache.seatunnel.api.table.schema.event.AlterTableDropColumnEvent;
import org.apache.seatunnel.api.table.schema.event.AlterTableModifyColumnEvent;
import org.apache.seatunnel.api.table.schema.event.RestoreTableSchemaEvent;
import org.apache.seatunnel.api.table.schema.event.SchemaChangeEvent;
import org.apache.seatunnel.api.table.type.BasicType;
import org.apache.seatunnel.api.table.type.SeaTunnelDataType;
import org.apache.seatunnel.api.table.type.SeaTunnelRow;
import org.apache.seatunnel.api.transform.SeaTunnelFlatMapTransform;
import org.apache.seatunnel.api.transform.SeaTunnelMapTransform;
import org.apache.seatunnel.api.transform.SeaTunnelTransform;
import org.apache.seatunnel.transform.exception.TransformCommonErrorCode;
import org.apache.seatunnel.transform.exception.TransformException;
import org.apache.seatunnel.transform.metadata.MetadataMultiCatalogTransform;
import org.apache.seatunnel.transform.rename.FieldRenameMultiCatalogTransform;
import org.apache.seatunnel.transform.rename.TableRenameMultiCatalogTransform;
import org.apache.seatunnel.transform.sql.SQLMultiCatalogFlatMapTransform;
import org.apache.seatunnel.translation.flink.schema.BroadcastSchemaSinkOperator;
import org.apache.seatunnel.translation.flink.schema.SchemaEvolutionControlMessage;

import org.apache.flink.api.common.functions.util.ListCollector;
import org.apache.flink.api.common.typeinfo.BasicTypeInfo;
import org.apache.flink.api.common.typeinfo.TypeInformation;
import org.apache.flink.configuration.Configuration;
import org.apache.flink.runtime.checkpoint.OperatorSubtaskState;
import org.apache.flink.runtime.execution.SuppressRestartsException;
import org.apache.flink.streaming.api.datastream.DataStream;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.flink.streaming.api.functions.sink.SinkFunction;
import org.apache.flink.streaming.api.graph.StreamEdge;
import org.apache.flink.streaming.api.graph.StreamGraph;
import org.apache.flink.streaming.api.graph.StreamNode;
import org.apache.flink.streaming.api.operators.StreamFlatMap;
import org.apache.flink.streaming.runtime.partitioner.KeyGroupStreamPartitioner;
import org.apache.flink.streaming.runtime.streamrecord.StreamRecord;
import org.apache.flink.streaming.util.AbstractStreamOperatorTestHarness;
import org.apache.flink.streaming.util.KeyedOneInputStreamOperatorTestHarness;

import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;
import org.mockito.Mockito;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.function.Function;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

class TransformExecuteProcessorTest {

    private static final String FIRST_SCHEMA_CHANGE_ID = "producer-1#1";
    private static final String SECOND_SCHEMA_CHANGE_ID = "producer-1#2";
    private static final int MAX_PARALLELISM = 16;

    @Test
    void mapFunctionPropagatesLifecycleExactlyOnce() {
        LifecycleTracker tracker = new LifecycleTracker();
        TransformExecuteProcessor.TransformMapFunction function =
                new TransformExecuteProcessor.TransformMapFunction(
                        new TrackingMapTransform(tracker));
        SeaTunnelRow row = new SeaTunnelRow(new Object[] {1});

        function.open(new Configuration());
        function.open(new Configuration());
        Assertions.assertSame(row, function.map(row));
        function.close();
        function.close();

        Assertions.assertEquals(1, tracker.openCount);
        Assertions.assertEquals(1, tracker.closeCount);
    }

    @Test
    void flatMapFunctionPropagatesLifecycleExactlyOnce() throws Exception {
        LifecycleTracker tracker = new LifecycleTracker();
        TransformExecuteProcessor.ArrayFlatMap function =
                new TransformExecuteProcessor.ArrayFlatMap(new TrackingFlatMapTransform(tracker));
        SeaTunnelRow row = new SeaTunnelRow(new Object[] {1});
        List<SeaTunnelRow> output = new ArrayList<>();

        function.open(new Configuration());
        function.open(new Configuration());
        function.flatMap(row, new ListCollector<>(output));
        function.close();
        function.close();

        Assertions.assertEquals(Collections.singletonList(row), output);
        Assertions.assertEquals(1, tracker.openCount);
        Assertions.assertEquals(1, tracker.closeCount);
    }

    @Test
    void closeFailureDoesNotEscapeLifecycleCallback() {
        LifecycleTracker tracker = new LifecycleTracker();
        tracker.failOnClose = true;
        TransformExecuteProcessor.TransformMapFunction function =
                new TransformExecuteProcessor.TransformMapFunction(
                        new TrackingMapTransform(tracker));

        function.open(new Configuration());
        Assertions.assertDoesNotThrow(function::close);
        Assertions.assertDoesNotThrow(function::close);

        Assertions.assertEquals(1, tracker.closeCount);
    }

    private static class LifecycleTracker {
        private int openCount;
        private int closeCount;
        private boolean failOnClose;
    }

    private abstract static class TrackingTransform {
        protected final LifecycleTracker tracker;

        private TrackingTransform(LifecycleTracker tracker) {
            this.tracker = tracker;
        }

        public String getPluginName() {
            return "lifecycle-test";
        }

        public void open() {
            tracker.openCount++;
        }

        public CatalogTable getProducedCatalogTable() {
            return null;
        }

        public List<CatalogTable> getProducedCatalogTables() {
            return Collections.emptyList();
        }

        public void close() {
            tracker.closeCount++;
            if (tracker.failOnClose) {
                throw new RuntimeException("expected close failure");
            }
        }
    }

    private static class TrackingMapTransform extends TrackingTransform
            implements SeaTunnelMapTransform<SeaTunnelRow> {

        private TrackingMapTransform(LifecycleTracker tracker) {
            super(tracker);
        }

        @Override
        public SeaTunnelRow map(SeaTunnelRow row) {
            return row;
        }
    }

    private static class TrackingFlatMapTransform extends TrackingTransform
            implements SeaTunnelFlatMapTransform<SeaTunnelRow> {

        private TrackingFlatMapTransform(LifecycleTracker tracker) {
            super(tracker);
        }

        @Override
        public List<SeaTunnelRow> flatMap(SeaTunnelRow row) {
            return Collections.singletonList(row);
        }
    }

    @Test
    void testReplacementRowRetainsSchemaDependency() {
        SeaTunnelRow input = new SeaTunnelRow(new Object[] {"before"});
        Map<String, Object> options = new HashMap<>();
        options.put(
                SchemaEvolutionControlMessage.REQUIRED_SCHEMA_CHANGE_ID, FIRST_SCHEMA_CHANGE_ID);
        input.setOptions(options);

        SeaTunnelRow result =
                TransformExecuteProcessor.mapRow(new TestingMapTransform(false), input);

        assertEquals("after", result.getField(0));
        assertEquals(
                FIRST_SCHEMA_CHANGE_ID,
                SchemaEvolutionControlMessage.requiredSchemaChangeId(result));
    }

    @Test
    void testFilteredSchemaEventRetainsDependencyIdAsNoopMarker() {
        AlterTableAddColumnEvent event =
                AlterTableAddColumnEvent.add(
                        TableIdentifier.of("catalog", "database", "table"),
                        PhysicalColumn.of(
                                "added_col", BasicType.STRING_TYPE, 64L, true, null, null));
        SeaTunnelRow schemaRow = new SeaTunnelRow(0);
        Map<String, Object> options = new HashMap<>();
        options.put(SchemaEvolutionControlMessage.SCHEMA_CHANGE_BROADCAST, event);
        options.put(SchemaEvolutionControlMessage.SCHEMA_CHANGE_ID, SECOND_SCHEMA_CHANGE_ID);
        schemaRow.setOptions(options);

        SeaTunnelRow result =
                TransformExecuteProcessor.mapRow(new TestingMapTransform(true), schemaRow);

        assertTrue(SchemaEvolutionControlMessage.isFilteredSchemaChange(result));
        assertEquals(SECOND_SCHEMA_CHANGE_ID, SchemaEvolutionControlMessage.schemaChangeId(result));
    }

    @Test
    void testSchemaEvolutionPreservesUpstreamParallelismForMapAndFlatMapTransforms() {
        StreamExecutionEnvironment env = StreamExecutionEnvironment.getExecutionEnvironment();
        env.setParallelism(4);
        FlinkRuntimeEnvironment runtimeEnvironment = Mockito.mock(FlinkRuntimeEnvironment.class);
        Mockito.when(runtimeEnvironment.getStreamExecutionEnvironment()).thenReturn(env);

        TransformExecuteProcessor processor =
                new TransformExecuteProcessor(
                        Collections.emptyList(),
                        ConfigFactory.empty(),
                        Collections.emptyList(),
                        Mockito.mock(JobContext.class));
        processor.setRuntimeEnvironment(runtimeEnvironment);

        DataStream<SeaTunnelRow> upstream =
                env.fromCollection(
                                Collections.singletonList(new SeaTunnelRow(0)),
                                TypeInformation.of(SeaTunnelRow.class))
                        .setParallelism(1);

        DataStream<SeaTunnelRow> mapOutput =
                processor.flinkTransform(new TestingMapTransform(false), upstream, true);
        DataStream<SeaTunnelRow> flatMapOutput =
                processor.flinkTransform(new TestingFlatMapTransform(), mapOutput, true);
        flatMapOutput.addSink(new SinkFunction<SeaTunnelRow>() {}).setParallelism(1);

        StreamGraph graph = env.getStreamGraph();
        for (StreamNode node : graph.getStreamNodes()) {
            assertEquals(1, node.getParallelism(), "Unexpected parallelism on " + node);
        }
    }

    private static final class TestingFlatMapTransform
            implements SeaTunnelFlatMapTransform<SeaTunnelRow> {

        @Override
        public List<SeaTunnelRow> flatMap(SeaTunnelRow row) {
            return Collections.singletonList(row);
        }

        @Override
        public CatalogTable getProducedCatalogTable() {
            return null;
        }

        @Override
        public List<CatalogTable> getProducedCatalogTables() {
            return Collections.emptyList();
        }

        @Override
        public String getPluginName() {
            return "test-flatmap";
        }
    }

    private static final class TestingMapTransform implements SeaTunnelMapTransform<SeaTunnelRow> {
        private final boolean filterSchemaEvent;

        private TestingMapTransform(boolean filterSchemaEvent) {
            this.filterSchemaEvent = filterSchemaEvent;
        }

        @Override
        public SeaTunnelRow map(SeaTunnelRow row) {
            return new SeaTunnelRow(new Object[] {"after"});
        }

        @Override
        public SchemaChangeEvent mapSchemaChangeEvent(SchemaChangeEvent schemaChangeEvent) {
            return filterSchemaEvent ? null : schemaChangeEvent;
        }

        @Override
        public CatalogTable getProducedCatalogTable() {
            return null;
        }

        @Override
        public List<CatalogTable> getProducedCatalogTables() {
            return Collections.emptyList();
        }

        @Override
        public String getPluginName() {
            return "test";
        }
    }

    @Test
    void testExecuteRoutesSchemaEvolutionSqlTransformThroughKeyedOperator() throws Exception {
        StreamExecutionEnvironment environment =
                StreamExecutionEnvironment.getExecutionEnvironment();
        environment.setParallelism(2);
        FlinkRuntimeEnvironment runtimeEnvironment = mock(FlinkRuntimeEnvironment.class);
        when(runtimeEnvironment.getStreamExecutionEnvironment()).thenReturn(environment);

        Config transformConfig =
                ConfigFactory.parseString(
                        "plugin_name = \"Sql\"\n"
                                + "plugin_input = \"products_src\"\n"
                                + "plugin_output = \"products_sql\"\n"
                                + "query = \"SELECT id, phone, weight FROM products_src\"");
        TransformExecuteProcessor processor =
                new TransformExecuteProcessor(
                        new ArrayList<>(),
                        ConfigFactory.empty(),
                        Collections.singletonList(transformConfig),
                        new JobContext());
        processor.setRuntimeEnvironment(runtimeEnvironment);

        CatalogTable inputTable = productsTable(BasicType.INT_TYPE, false);
        DataStreamTableInfo upstream =
                new DataStreamTableInfo(
                        environment.fromCollection(
                                Collections.singletonList(new SeaTunnelRow(0)),
                                TypeInformation.of(SeaTunnelRow.class)),
                        Collections.singletonList(inputTable),
                        "products_src",
                        true);

        List<DataStreamTableInfo> outputs = processor.execute(Collections.singletonList(upstream));
        DataStreamTableInfo sqlOutput = outputs.get(outputs.size() - 1);
        assertTrue(sqlOutput.isSchemaEvolutionEnabled());
        sqlOutput.getDataStream().addSink(new SinkFunction<SeaTunnelRow>() {});

        StreamGraph streamGraph = environment.getStreamGraph();
        StreamNode sqlNode =
                streamGraph.getStreamNodes().stream()
                        .filter(node -> "Sql-Transform".equals(node.getOperatorName()))
                        .findFirst()
                        .orElse(null);

        assertNotNull(sqlNode);
        assertNotNull(sqlNode.getStateKeySerializer());
        assertEquals(
                1,
                sqlNode.getInEdges().stream()
                        .map(StreamEdge::getPartitioner)
                        .filter(KeyGroupStreamPartitioner.class::isInstance)
                        .count());
    }

    @Test
    void testSqlProjectionSchemaEvolutionAndRecoveryThroughFlinkProtocol() throws Exception {
        CatalogTable initialInput = productsTable(BasicType.INT_TYPE, false);
        String query =
                "SELECT id, CONCAT(SUBSTRING(phone, 1, 3), '****') AS phone, "
                        + "weight AS item_weight FROM products";
        try (ProtocolPipeline pipeline = ProtocolPipeline.forSql(initialInput, query)) {
            pipeline.processData(0, new Object[] {1, "13812345678", 10});
            List<SeaTunnelRow> sinkRows = pipeline.sinkValues();
            assertEquals(1, sinkRows.size());
            assertArrayEquals(new Object[] {1, "138****", 10}, sinkRows.get(0).getFields());

            CatalogTable afterAdd = productsTable(BasicType.INT_TYPE, true);
            AlterTableAddColumnEvent addNotes =
                    AlterTableAddColumnEvent.add(
                            initialInput.getTableId(),
                            PhysicalColumn.of(
                                    "notes", BasicType.STRING_TYPE, 64L, true, null, null));
            addNotes.setChangeAfter(afterAdd);
            pipeline.processControl(1, addNotes);
            pipeline.processData(1, new Object[] {2, "13987654321", 20, "ignored-note"});

            sinkRows = pipeline.sinkValues();
            assertEquals(2, sinkRows.size());
            assertNull(sinkSchemaEvent(sinkRows.get(1)));
            assertArrayEquals(new Object[] {2, "139****", 20}, sinkRows.get(1).getFields());

            CatalogTable afterModify = productsTable(BasicType.LONG_TYPE, true);
            AlterTableModifyColumnEvent modifyWeight =
                    AlterTableModifyColumnEvent.modify(
                            initialInput.getTableId(),
                            PhysicalColumn.of(
                                    "weight", BasicType.LONG_TYPE, 20L, true, null, null));
            modifyWeight.setChangeAfter(afterModify);
            pipeline.processControl(2, modifyWeight);
            pipeline.processData(2, new Object[] {3, "13600001111", 3000000000L, "still-ignored"});

            sinkRows = pipeline.sinkValues();
            assertEquals(4, sinkRows.size());
            SchemaChangeEvent sinkModify = sinkSchemaEvent(sinkRows.get(2));
            assertInstanceOf(AlterTableModifyColumnEvent.class, sinkModify);
            assertEquals(
                    "item_weight",
                    ((AlterTableModifyColumnEvent) sinkModify).getColumn().getName());
            assertEquals(
                    BasicType.LONG_TYPE,
                    ((AlterTableModifyColumnEvent) sinkModify).getColumn().getDataType());
            assertArrayEquals(
                    new Object[] {3, "136****", 3000000000L}, sinkRows.get(3).getFields());

            try (ProtocolPipeline restored =
                    pipeline.snapshotAndRestore(1L, initialInput, t -> sqlTransform(t, query))) {
                restored.processData(
                        2, new Object[] {4, "13799998888", 4000000000L, "post-restore"});

                List<SeaTunnelRow> restoredRows = restored.sinkValues();
                assertEquals(2, restoredRows.size());
                assertInstanceOf(
                        RestoreTableSchemaEvent.class, sinkSchemaEvent(restoredRows.get(0)));
                assertArrayEquals(
                        new Object[] {4, "137****", 4000000000L}, restoredRows.get(1).getFields());

                restored.processControl(3, new RestoreTableSchemaEvent(afterModify));
                restored.processData(
                        3, new Object[] {5, "13511112222", 5000000000L, "post-restore-2"});
                restoredRows = restored.sinkValues();
                assertEquals(4, restoredRows.size());
                assertInstanceOf(
                        RestoreTableSchemaEvent.class, sinkSchemaEvent(restoredRows.get(2)));
                assertArrayEquals(
                        new Object[] {5, "135****", 5000000000L}, restoredRows.get(3).getFields());

                AlterTableDropColumnEvent dropPhone =
                        new AlterTableDropColumnEvent(initialInput.getTableId(), "phone");
                SuppressRestartsException failure =
                        assertThrows(
                                SuppressRestartsException.class,
                                () -> restored.processControl(4, dropPhone));
                TransformException cause =
                        assertInstanceOf(TransformException.class, failure.getCause());
                assertEquals(
                        TransformCommonErrorCode.SQL_SCHEMA_CHANGE_INCOMPATIBLE,
                        cause.getSeaTunnelErrorCode());
            }
        }
    }

    @Test
    void testSqlStarProjectionPropagatesAddColumnAndSurvivesRestore() throws Exception {
        CatalogTable initialInput = productsTable(BasicType.INT_TYPE, false);
        try (ProtocolPipeline pipeline =
                ProtocolPipeline.forSql(initialInput, "SELECT * FROM products")) {
            CatalogTable afterAdd = productsTable(BasicType.INT_TYPE, true);
            AlterTableAddColumnEvent addNotes =
                    AlterTableAddColumnEvent.add(
                            initialInput.getTableId(),
                            PhysicalColumn.of(
                                    "notes", BasicType.STRING_TYPE, 64L, true, null, null));
            addNotes.setChangeAfter(afterAdd);

            pipeline.processControl(1, addNotes);
            pipeline.processData(1, new Object[] {1, "13800000000", 10, "hello"});

            List<SeaTunnelRow> sinkRows = pipeline.sinkValues();
            assertEquals(2, sinkRows.size());
            assertInstanceOf(AlterTableAddColumnEvent.class, sinkSchemaEvent(sinkRows.get(0)));
            assertArrayEquals(
                    new Object[] {1, "13800000000", 10, "hello"}, sinkRows.get(1).getFields());

            try (ProtocolPipeline restored =
                    pipeline.snapshotAndRestore(
                            1L, initialInput, t -> sqlTransform(t, "SELECT * FROM products"))) {
                restored.processData(1, new Object[] {2, "13900000000", 20, "world"});

                List<SeaTunnelRow> restoredRows = restored.sinkValues();
                assertEquals(2, restoredRows.size());
                assertInstanceOf(
                        RestoreTableSchemaEvent.class, sinkSchemaEvent(restoredRows.get(0)));
                assertArrayEquals(
                        new Object[] {2, "13900000000", 20, "world"},
                        restoredRows.get(1).getFields());
            }
        }
    }

    @Test
    void testKeySelectorAndMultiTableSqlTransformIsolatePerTableStateAndDedupControls()
            throws Exception {
        CatalogTable tableA = productsTable("products_a", BasicType.INT_TYPE, false);
        CatalogTable tableB = productsTable("products_b", BasicType.INT_TYPE, false);
        String keyA = tableA.getTablePath().toString();
        String keyB = tableB.getTablePath().toString();

        SchemaEvolutionTransformFunction.TableKeySelector keySelector =
                new SchemaEvolutionTransformFunction.TableKeySelector();

        AlterTableAddColumnEvent addOnA =
                AlterTableAddColumnEvent.add(
                        tableA.getTableId(),
                        PhysicalColumn.of("notes", BasicType.STRING_TYPE, 64L, true, null, null));
        addOnA.setChangeAfter(productsTable("products_a", BasicType.INT_TYPE, true));
        SeaTunnelRow controlA = broadcastControl(1, addOnA);

        assertEquals(keyA, keySelector.getKey(controlA));

        SeaTunnelRow rowB = new SeaTunnelRow(new Object[] {1, "13800000000", 10});
        rowB.setTableId(keyB);
        SchemaEvolutionControlMessage.requireSchemaChange(rowB, "producer#1");
        assertEquals(keyB, keySelector.getKey(rowB));

        Map<String, Object> configMap = new HashMap<>();
        configMap.put("query", "SELECT * FROM products_a");
        configMap.put("table_match_regex", ".*products_a");
        SQLMultiCatalogFlatMapTransform sqlTransform =
                new SQLMultiCatalogFlatMapTransform(
                        Arrays.asList(tableA.copy(), tableB.copy()),
                        ReadonlyConfig.fromMap(configMap));

        try (KeyedOneInputStreamOperatorTestHarness<String, SeaTunnelRow, SeaTunnelRow> harness =
                openTransformHarness(
                        sqlTransform, Arrays.asList(tableA.copy(), tableB.copy()), null, 1, 0)) {
            harness.processElement(rowB, 1L);
            List<SeaTunnelRow> emitted = harness.extractOutputValues();
            assertEquals(1, emitted.size());
            assertEquals(keyB, emitted.get(0).getTableId());
            assertEquals(
                    "producer#1",
                    SchemaEvolutionControlMessage.requiredSchemaChangeId(emitted.get(0)));

            harness.processElement(controlA, 2L);
            harness.processElement(controlA, 3L);
            emitted = harness.extractOutputValues();
            assertEquals(2, emitted.size());
            assertTrue(SchemaEvolutionControlMessage.isSchemaBroadcast(emitted.get(1)));

            SeaTunnelRow rowA = new SeaTunnelRow(new Object[] {2, "13900000000", 20, "new-note"});
            rowA.setTableId(keyA);
            SchemaEvolutionControlMessage.requireSchemaChange(rowA, "producer#1");
            harness.processElement(rowA, 4L);
            emitted = harness.extractOutputValues();
            assertEquals(3, emitted.size());
            assertArrayEquals(
                    new Object[] {2, "13900000000", 20, "new-note"}, emitted.get(2).getFields());
        }
    }

    @Test
    void testKeyedMapTransformCopiesTableIdWhenOutputRowOmitsIt() throws Exception {
        CatalogTable tableA = productsTable("products_a", BasicType.INT_TYPE, false);
        String keyA = tableA.getTablePath().toString();

        try (KeyedOneInputStreamOperatorTestHarness<String, SeaTunnelRow, SeaTunnelRow> harness =
                openTransformHarness(
                        new TestingMapTransform(false),
                        Collections.singletonList(tableA),
                        null,
                        1,
                        0)) {
            SeaTunnelRow input = new SeaTunnelRow(new Object[] {"before"});
            input.setTableId(keyA);
            SchemaEvolutionControlMessage.requireSchemaChange(input, FIRST_SCHEMA_CHANGE_ID);
            harness.processElement(input, 1L);

            List<SeaTunnelRow> output = harness.extractOutputValues();
            assertEquals(1, output.size());
            assertEquals(keyA, output.get(0).getTableId());
            assertEquals(
                    FIRST_SCHEMA_CHANGE_ID,
                    SchemaEvolutionControlMessage.requiredSchemaChangeId(output.get(0)));
        }
    }

    @Test
    void testChainedMetadataAndSqlProjectionAdoptsUpstreamColumnOrderBeforeAndAfterRestore()
            throws Exception {
        CatalogTable tableA = productsTable("products", BasicType.INT_TYPE, false);
        CatalogTable tableB = productsTable("orders", BasicType.INT_TYPE, false);
        List<CatalogTable> sourceTables = Arrays.asList(tableA.copy(), tableB.copy());

        Map<String, String> metadataFields = new HashMap<>();
        metadataFields.put("Table", "c_table");
        Map<String, Object> metadataConfig = new HashMap<>();
        metadataConfig.put("metadata_fields", metadataFields);
        MetadataMultiCatalogTransform metadataTransform =
                new MetadataMultiCatalogTransform(
                        sourceTables, ReadonlyConfig.fromMap(metadataConfig));

        Map<String, Object> sqlConfig = new HashMap<>();
        sqlConfig.put("query", "SELECT id, c_table FROM products");
        sqlConfig.put("table_match_regex", ".*products");
        List<CatalogTable> metadataProduced = metadataTransform.getProducedCatalogTables();
        SQLMultiCatalogFlatMapTransform sqlTransform =
                new SQLMultiCatalogFlatMapTransform(
                        Arrays.asList(
                                metadataProduced.get(0).copy(), metadataProduced.get(1).copy()),
                        ReadonlyConfig.fromMap(sqlConfig));

        String keyA = tableA.getTablePath().toString();
        String keyB = tableB.getTablePath().toString();

        OperatorSubtaskState metaSnapshot;
        OperatorSubtaskState sqlSnapshot;
        try (KeyedOneInputStreamOperatorTestHarness<String, SeaTunnelRow, SeaTunnelRow>
                        metaHarness =
                                openTransformHarness(metadataTransform, sourceTables, null, 1, 0);
                KeyedOneInputStreamOperatorTestHarness<String, SeaTunnelRow, SeaTunnelRow>
                        sqlHarness =
                                openTransformHarness(
                                        sqlTransform,
                                        Arrays.asList(
                                                metadataProduced.get(0).copy(),
                                                metadataProduced.get(1).copy()),
                                        null,
                                        1,
                                        0)) {
            SeaTunnelRow rowBeforeAdd = new SeaTunnelRow(new Object[] {1, "13812345678", 10});
            rowBeforeAdd.setTableId(keyA);
            List<SeaTunnelRow> projectedBefore =
                    processChained(metaHarness, sqlHarness, rowBeforeAdd, 1L);
            assertArrayEquals(new Object[] {1, "products"}, projectedBefore.get(0).getFields());

            AlterTableAddColumnEvent addNotes =
                    AlterTableAddColumnEvent.add(
                            tableA.getTableId(),
                            PhysicalColumn.of(
                                    "notes", BasicType.STRING_TYPE, 64L, true, null, null));
            addNotes.setChangeAfter(productsTable("products", BasicType.INT_TYPE, true));
            List<SeaTunnelRow> sqlControlOut =
                    processChained(metaHarness, sqlHarness, broadcastControl(1, addNotes), 2L);
            assertTrue(SchemaEvolutionControlMessage.isFilteredSchemaChange(sqlControlOut.get(0)));

            SeaTunnelRow rowAfterAdd =
                    new SeaTunnelRow(new Object[] {2, "13987654321", 20, "unprojected-note"});
            rowAfterAdd.setTableId(keyA);
            SchemaEvolutionControlMessage.requireSchemaChange(rowAfterAdd, "producer#1");
            List<SeaTunnelRow> projectedPostAdd =
                    processChained(metaHarness, sqlHarness, rowAfterAdd, 3L);
            assertArrayEquals(new Object[] {2, "products"}, projectedPostAdd.get(0).getFields());

            SeaTunnelRow orderRow = new SeaTunnelRow(new Object[] {9, "13600000000", 5});
            orderRow.setTableId(keyB);
            List<SeaTunnelRow> orderAfterSql =
                    processChained(metaHarness, sqlHarness, orderRow, 4L);
            assertArrayEquals(
                    new Object[] {9, "13600000000", 5, "orders"}, orderAfterSql.get(0).getFields());

            metaSnapshot = metaHarness.snapshot(1L, 10L);
            sqlSnapshot = sqlHarness.snapshot(1L, 10L);
        }

        // Simulate a resubmit where orders already added "notes" in the external database before
        // its buffered DDL drained, while products processes a restored row and another DDL first.
        CatalogTable mutatedStartupOrders = productsTable("orders", BasicType.INT_TYPE, true);
        List<CatalogTable> resubmitStartupTables =
                Arrays.asList(tableA.copy(), mutatedStartupOrders.copy());
        MetadataMultiCatalogTransform restoredMetaTransform =
                new MetadataMultiCatalogTransform(
                        resubmitStartupTables, ReadonlyConfig.fromMap(metadataConfig));
        List<CatalogTable> freshMetaProduced = restoredMetaTransform.getProducedCatalogTables();
        SQLMultiCatalogFlatMapTransform restoredSqlTransform =
                new SQLMultiCatalogFlatMapTransform(
                        Arrays.asList(
                                freshMetaProduced.get(0).copy(), freshMetaProduced.get(1).copy()),
                        ReadonlyConfig.fromMap(sqlConfig));

        try (KeyedOneInputStreamOperatorTestHarness<String, SeaTunnelRow, SeaTunnelRow>
                        restoredMeta =
                                openTransformHarness(
                                        restoredMetaTransform,
                                        resubmitStartupTables,
                                        metaSnapshot,
                                        1,
                                        0);
                KeyedOneInputStreamOperatorTestHarness<String, SeaTunnelRow, SeaTunnelRow>
                        restoredSql =
                                openTransformHarness(
                                        restoredSqlTransform,
                                        Arrays.asList(
                                                freshMetaProduced.get(0).copy(),
                                                freshMetaProduced.get(1).copy()),
                                        sqlSnapshot,
                                        1,
                                        0)) {
            SeaTunnelRow rowAfterRestore =
                    new SeaTunnelRow(new Object[] {3, "13700001111", 30, "restored-note"});
            rowAfterRestore.setTableId(keyA);
            SchemaEvolutionControlMessage.requireSchemaChange(rowAfterRestore, "producer#1");
            List<SeaTunnelRow> projectedAfterRestore =
                    processChained(restoredMeta, restoredSql, rowAfterRestore, 11L);
            assertArrayEquals(
                    new Object[] {3, "products"}, projectedAfterRestore.get(0).getFields());

            AlterTableModifyColumnEvent modifyWeightOnProducts =
                    AlterTableModifyColumnEvent.modify(
                            tableA.getTableId(),
                            PhysicalColumn.of(
                                    "weight", BasicType.LONG_TYPE, 20L, true, null, null));
            modifyWeightOnProducts.setChangeAfter(
                    productsTable("products", BasicType.LONG_TYPE, true));
            processChained(
                    restoredMeta, restoredSql, broadcastControl(2, modifyWeightOnProducts), 12L);

            // Orders still uses its pre-DDL 3-column baseline until its own buffered DDL arrives.
            SeaTunnelRow preDdlOrderRow = new SeaTunnelRow(new Object[] {10, "13500000000", 8});
            preDdlOrderRow.setTableId(keyB);
            List<SeaTunnelRow> orderBeforeOwnDdl =
                    processChained(restoredMeta, restoredSql, preDdlOrderRow, 13L);
            assertArrayEquals(
                    new Object[] {10, "13500000000", 8, "orders"},
                    orderBeforeOwnDdl.get(0).getFields());
        }
    }

    @Test
    void testResubmitWithChangedStartupCatalogAndRescaleReplaysFirstPendingDrop() throws Exception {
        CatalogTable preDropCatalog = productsTable(BasicType.INT_TYPE, true);
        CatalogTable postDropCatalog = productsTable(BasicType.INT_TYPE, false);
        String query = "SELECT id FROM products";

        try (ProtocolPipeline withPriorData = ProtocolPipeline.forSql(preDropCatalog, query)) {
            withPriorData.processData(0, new Object[] {1, "13800000000", 10, "initial-note"});
            assertEquals(1, withPriorData.sinkValues().size());
            assertArrayEquals(new Object[] {1}, withPriorData.sinkValues().get(0).getFields());

            try (ProtocolPipeline restoredWithPriorData =
                    withPriorData.snapshotAndRestore(
                            1L, postDropCatalog, t -> sqlTransform(t, query))) {
                AlterTableDropColumnEvent dropNotes =
                        new AlterTableDropColumnEvent(preDropCatalog.getTableId(), "notes");
                dropNotes.setChangeAfter(postDropCatalog.copy());
                restoredWithPriorData.processControl(1, dropNotes);
                restoredWithPriorData.processData(1, new Object[] {2, "13900000000", 20});

                assertEquals(1, restoredWithPriorData.sinkValues().size());
                assertArrayEquals(
                        new Object[] {2}, restoredWithPriorData.sinkValues().get(0).getFields());
            }
        }

        // Verify union baseline snapshot across 2 parallel subtasks (only subtask 0 writes
        // baselineTables) followed by rescale down to 1 subtask with changed startup catalog.
        Map<String, Object> sqlConfig = Collections.singletonMap("query", query);
        OperatorSubtaskState rescaledBaselineState;
        try (KeyedOneInputStreamOperatorTestHarness<String, SeaTunnelRow, SeaTunnelRow> subtask0 =
                        openTransformHarness(
                                new SQLMultiCatalogFlatMapTransform(
                                        Collections.singletonList(preDropCatalog.copy()),
                                        ReadonlyConfig.fromMap(sqlConfig)),
                                Collections.singletonList(preDropCatalog.copy()),
                                null,
                                2,
                                0);
                KeyedOneInputStreamOperatorTestHarness<String, SeaTunnelRow, SeaTunnelRow>
                        subtask1 =
                                openTransformHarness(
                                        new SQLMultiCatalogFlatMapTransform(
                                                Collections.singletonList(preDropCatalog.copy()),
                                                ReadonlyConfig.fromMap(sqlConfig)),
                                        Collections.singletonList(preDropCatalog.copy()),
                                        null,
                                        2,
                                        1)) {
            OperatorSubtaskState merged =
                    AbstractStreamOperatorTestHarness.repackageState(
                            subtask0.snapshot(1L, 10L), subtask1.snapshot(1L, 10L));
            rescaledBaselineState =
                    AbstractStreamOperatorTestHarness.repartitionOperatorState(
                            merged, MAX_PARALLELISM, 2, 1, 0);
        }

        try (KeyedOneInputStreamOperatorTestHarness<String, SeaTunnelRow, SeaTunnelRow>
                rescaledRestored =
                        openTransformHarness(
                                new SQLMultiCatalogFlatMapTransform(
                                        Collections.singletonList(postDropCatalog.copy()),
                                        ReadonlyConfig.fromMap(sqlConfig)),
                                Collections.singletonList(postDropCatalog.copy()),
                                rescaledBaselineState,
                                1,
                                0)) {
            AlterTableDropColumnEvent firstDropWithoutData =
                    new AlterTableDropColumnEvent(preDropCatalog.getTableId(), "notes");
            firstDropWithoutData.setChangeAfter(postDropCatalog.copy());
            rescaledRestored.processElement(broadcastControl(1, firstDropWithoutData), 20L);

            SeaTunnelRow postDropRow = new SeaTunnelRow(new Object[] {5, "13500000000", 50});
            postDropRow.setTableId(preDropCatalog.getTablePath().toString());
            SchemaEvolutionControlMessage.requireSchemaChange(postDropRow, "producer#1");
            rescaledRestored.processElement(postDropRow, 21L);

            List<SeaTunnelRow> emitted = rescaledRestored.extractOutputValues();
            assertEquals(2, emitted.size());
            assertTrue(SchemaEvolutionControlMessage.isFilteredSchemaChange(emitted.get(0)));
            assertArrayEquals(new Object[] {5}, emitted.get(1).getFields());
        }
    }

    @Test
    void testTableRenameAndFieldRenamePreservePostChangeCatalogAcrossCheckpointAndSqlChain()
            throws Exception {
        CatalogTable initialInput = productsTable(BasicType.INT_TYPE, false);
        ReadonlyConfig tableRenameConfig =
                ReadonlyConfig.fromConfig(ConfigFactory.parseString("suffix = \"_v2\""));
        TableRenameMultiCatalogTransform tableRename =
                new TableRenameMultiCatalogTransform(
                        Collections.singletonList(initialInput.copy()), tableRenameConfig);

        try (ProtocolPipeline renamePipeline = ProtocolPipeline.of(initialInput, tableRename)) {
            CatalogTable afterAdd = productsTable(BasicType.INT_TYPE, true);
            AlterTableAddColumnEvent addNotes =
                    AlterTableAddColumnEvent.add(
                            initialInput.getTableId(),
                            PhysicalColumn.of(
                                    "notes", BasicType.STRING_TYPE, 64L, true, null, null));
            addNotes.setChangeAfter(afterAdd);
            renamePipeline.processControl(1, addNotes);
            renamePipeline.processData(1, new Object[] {1, "13800000000", 10, "renamed-note"});

            List<SeaTunnelRow> sinkRows = renamePipeline.sinkValues();
            assertEquals(2, sinkRows.size());
            SchemaChangeEvent sinkAdd = sinkSchemaEvent(sinkRows.get(0));
            assertInstanceOf(AlterTableAddColumnEvent.class, sinkAdd);
            assertEquals("shop.products_v2", sinkAdd.tablePath().toString());
            assertEquals(4, sinkAdd.getChangeAfter().getTableSchema().getColumns().size());
            assertEquals("shop.products_v2", sinkRows.get(1).getTableId());

            try (ProtocolPipeline restoredRename =
                    renamePipeline.snapshotAndRestore(
                            1L,
                            initialInput,
                            t ->
                                    new TableRenameMultiCatalogTransform(
                                            Collections.singletonList(t.copy()),
                                            tableRenameConfig))) {
                restoredRename.processData(1, new Object[] {2, "13900000000", 20, "after-restore"});
                List<SeaTunnelRow> restoredRows = restoredRename.sinkValues();
                assertEquals(2, restoredRows.size());
                RestoreTableSchemaEvent restoreEvent =
                        assertInstanceOf(
                                RestoreTableSchemaEvent.class,
                                sinkSchemaEvent(restoredRows.get(0)));
                assertEquals(4, restoreEvent.getChangeAfter().getTableSchema().getColumns().size());
                assertArrayEquals(
                        new Object[] {2, "13900000000", 20, "after-restore"},
                        restoredRows.get(1).getFields());
            }
        }

        // Verify FieldRename -> Sql chain propagates post-DDL renamed catalog without mismatch.
        ReadonlyConfig fieldRenameConfig =
                ReadonlyConfig.fromConfig(ConfigFactory.parseString("convert_case = \"UPPER\""));
        FieldRenameMultiCatalogTransform fieldRename =
                new FieldRenameMultiCatalogTransform(
                        Collections.singletonList(initialInput.copy()), fieldRenameConfig);
        List<CatalogTable> upperProduced = fieldRename.getProducedCatalogTables();
        CatalogTable afterAdd = productsTable(BasicType.INT_TYPE, true);
        FieldRenameMultiCatalogTransform fieldRenameAfterAdd =
                new FieldRenameMultiCatalogTransform(
                        Collections.singletonList(afterAdd.copy()), fieldRenameConfig);
        SQLMultiCatalogFlatMapTransform sqlStar =
                sqlTransform(upperProduced.get(0), "SELECT * FROM products");

        try (KeyedOneInputStreamOperatorTestHarness<String, SeaTunnelRow, SeaTunnelRow>
                        renameHarness =
                                openTransformHarness(
                                        fieldRename,
                                        Collections.singletonList(initialInput.copy()),
                                        null,
                                        1,
                                        0);
                KeyedOneInputStreamOperatorTestHarness<String, SeaTunnelRow, SeaTunnelRow>
                        sqlHarness =
                                openTransformHarness(
                                        sqlStar,
                                        Collections.singletonList(upperProduced.get(0).copy()),
                                        null,
                                        1,
                                        0)) {
            AlterTableAddColumnEvent addNotes =
                    AlterTableAddColumnEvent.add(
                            initialInput.getTableId(),
                            PhysicalColumn.of(
                                    "notes", BasicType.STRING_TYPE, 64L, true, null, null));
            addNotes.setChangeAfter(afterAdd);

            List<SeaTunnelRow> chainedControl =
                    processChained(renameHarness, sqlHarness, broadcastControl(1, addNotes), 1L);
            SchemaChangeEvent sqlEvent =
                    SchemaEvolutionControlMessage.schemaChangeEvent(chainedControl.get(0));
            assertNotNull(sqlEvent);
            assertEquals(
                    fieldRenameAfterAdd.getProducedCatalogTables().get(0).getTableSchema(),
                    sqlEvent.getChangeAfter().getTableSchema());

            SeaTunnelRow dataRow = new SeaTunnelRow(new Object[] {7, "13700000000", 35, "ok"});
            dataRow.setTableId(initialInput.getTablePath().toString());
            SchemaEvolutionControlMessage.requireSchemaChange(dataRow, "producer#1");
            List<SeaTunnelRow> chainedData = processChained(renameHarness, sqlHarness, dataRow, 2L);
            assertArrayEquals(
                    new Object[] {7, "13700000000", 35, "ok"}, chainedData.get(0).getFields());
        }
    }

    @Test
    void testMissingChangeAfterWithUnresolvableEventFailsWithoutAdvancingSequence()
            throws Exception {
        CatalogTable initialInput = productsTable(BasicType.INT_TYPE, false);
        try (KeyedOneInputStreamOperatorTestHarness<String, SeaTunnelRow, SeaTunnelRow> harness =
                openTransformHarness(
                        new TestingMapTransform(false),
                        Collections.singletonList(initialInput.copy()),
                        null,
                        1,
                        0)) {
            AlterTableAddColumnEvent addAfterMissingColumn =
                    AlterTableAddColumnEvent.addAfter(
                            initialInput.getTableId(),
                            PhysicalColumn.of(
                                    "notes", BasicType.STRING_TYPE, 64L, true, null, null),
                            "missing_anchor");
            assertThrows(
                    SuppressRestartsException.class,
                    () -> harness.processElement(broadcastControl(1, addAfterMissingColumn), 1L));
            assertTrue(harness.extractOutputValues().isEmpty());
        }
    }

    private static List<SeaTunnelRow> processChained(
            KeyedOneInputStreamOperatorTestHarness<String, SeaTunnelRow, SeaTunnelRow> first,
            KeyedOneInputStreamOperatorTestHarness<String, SeaTunnelRow, SeaTunnelRow> second,
            SeaTunnelRow input,
            long timestamp)
            throws Exception {
        int firstOffset = first.extractOutputValues().size();
        first.processElement(input, timestamp);
        List<SeaTunnelRow> firstAll = first.extractOutputValues();
        int secondOffset = second.extractOutputValues().size();
        for (int i = firstOffset; i < firstAll.size(); i++) {
            second.processElement(firstAll.get(i), timestamp);
        }
        List<SeaTunnelRow> secondAll = second.extractOutputValues();
        return new ArrayList<>(secondAll.subList(secondOffset, secondAll.size()));
    }

    private static KeyedOneInputStreamOperatorTestHarness<String, SeaTunnelRow, SeaTunnelRow>
            openTransformHarness(
                    SeaTunnelTransform<SeaTunnelRow> transform,
                    List<CatalogTable> inputTables,
                    OperatorSubtaskState state,
                    int parallelism,
                    int subtaskIndex)
                    throws Exception {
        SchemaEvolutionTransformFunction function =
                new SchemaEvolutionTransformFunction(transform, inputTables);
        KeyedOneInputStreamOperatorTestHarness<String, SeaTunnelRow, SeaTunnelRow> harness =
                new KeyedOneInputStreamOperatorTestHarness<>(
                        new StreamFlatMap<>(function),
                        new SchemaEvolutionTransformFunction.TableKeySelector(),
                        BasicTypeInfo.STRING_TYPE_INFO,
                        MAX_PARALLELISM,
                        parallelism,
                        subtaskIndex);
        harness.setup();
        if (state != null) {
            harness.initializeState(state);
        }
        harness.open();
        return harness;
    }

    private static CatalogTable productsTable(SeaTunnelDataType<?> weightType, boolean withNotes) {
        return productsTable("products", weightType, withNotes);
    }

    private static CatalogTable productsTable(
            String tableName, SeaTunnelDataType<?> weightType, boolean withNotes) {
        TableIdentifier id = TableIdentifier.of("mysql", "shop", tableName);
        TableSchema.Builder builder =
                TableSchema.builder()
                        .primaryKey(PrimaryKey.of("pk_id", Collections.singletonList("id")))
                        .column(PhysicalColumn.of("id", BasicType.INT_TYPE, 11L, false, null, null))
                        .column(
                                PhysicalColumn.of(
                                        "phone", BasicType.STRING_TYPE, 32L, true, null, null))
                        .column(PhysicalColumn.of("weight", weightType, 20L, true, null, null));
        if (withNotes) {
            builder.column(
                    PhysicalColumn.of("notes", BasicType.STRING_TYPE, 64L, true, null, null));
        }
        return CatalogTable.of(
                id, builder.build(), Collections.emptyMap(), Collections.emptyList(), null);
    }

    private static SeaTunnelRow broadcastControl(long sequence, SchemaChangeEvent event) {
        SeaTunnelRow control = new SeaTunnelRow(0);
        Map<String, Object> options = new HashMap<>();
        options.put(SchemaEvolutionControlMessage.SCHEMA_CHANGE_BROADCAST, event);
        options.put(SchemaEvolutionControlMessage.SCHEMA_CHANGE_ID, "producer#" + sequence);
        control.setOptions(options);
        return control;
    }

    private static SchemaChangeEvent sinkSchemaEvent(SeaTunnelRow row) {
        Map<String, Object> options = row.getOptions();
        if (options == null) {
            return null;
        }
        return (SchemaChangeEvent) options.get(SchemaEvolutionControlMessage.SCHEMA_CHANGE_EVENT);
    }

    private static SQLMultiCatalogFlatMapTransform sqlTransform(CatalogTable input, String query) {
        return new SQLMultiCatalogFlatMapTransform(
                Collections.singletonList(input.copy()),
                ReadonlyConfig.fromMap(Collections.singletonMap("query", query)));
    }

    private static final class ProtocolPipeline implements AutoCloseable {
        private final String sourceTableKey;
        private final Set<String> sinkTableIds = new LinkedHashSet<>();
        private final KeyedOneInputStreamOperatorTestHarness<String, SeaTunnelRow, SeaTunnelRow>
                transformHarness;
        private final KeyedOneInputStreamOperatorTestHarness<String, SeaTunnelRow, SeaTunnelRow>
                sinkHarness;
        private int forwardedCount;
        private long recordTimestamp = 1L;

        static ProtocolPipeline forSql(CatalogTable initialInput, String query) throws Exception {
            return of(initialInput, sqlTransform(initialInput, query));
        }

        static ProtocolPipeline of(
                CatalogTable initialInput, SeaTunnelTransform<SeaTunnelRow> transform)
                throws Exception {
            return new ProtocolPipeline(initialInput, transform, null, null);
        }

        private ProtocolPipeline(
                CatalogTable initialInput,
                SeaTunnelTransform<SeaTunnelRow> transform,
                OperatorSubtaskState transformState,
                OperatorSubtaskState sinkState)
                throws Exception {
            this.sourceTableKey = initialInput.getTablePath().toString();
            List<CatalogTable> producedTables = transform.getProducedCatalogTables();
            for (CatalogTable producedTable : producedTables) {
                sinkTableIds.add(producedTable.getTablePath().toString());
            }
            this.transformHarness =
                    openTransformHarness(
                            transform,
                            Collections.singletonList(initialInput.copy()),
                            transformState,
                            1,
                            0);
            this.sinkHarness =
                    new KeyedOneInputStreamOperatorTestHarness<>(
                            new BroadcastSchemaSinkOperator(producedTables),
                            SeaTunnelRow::getTableId,
                            BasicTypeInfo.STRING_TYPE_INFO,
                            MAX_PARALLELISM,
                            1,
                            0);
            this.sinkHarness.setup();
            if (sinkState != null) {
                this.sinkHarness.initializeState(sinkState);
            }
            this.sinkHarness.open();
        }

        private void processControl(long sequence, SchemaChangeEvent event) throws Exception {
            transformHarness.processElement(broadcastControl(sequence, event), recordTimestamp++);
            forwardToSink();
        }

        private void processData(long requiredSequence, Object[] fields) throws Exception {
            SeaTunnelRow row = new SeaTunnelRow(fields);
            row.setTableId(sourceTableKey);
            if (requiredSequence > 0) {
                SchemaEvolutionControlMessage.requireSchemaChange(
                        row, "producer#" + requiredSequence);
            }
            transformHarness.processElement(row, recordTimestamp++);
            forwardToSink();
        }

        private void forwardToSink() throws Exception {
            List<SeaTunnelRow> allTransformOut = transformHarness.extractOutputValues();
            while (forwardedCount < allTransformOut.size()) {
                SeaTunnelRow row = allTransformOut.get(forwardedCount++);
                if (SchemaEvolutionControlMessage.isSchemaBroadcast(row)) {
                    for (String sinkTableId : sinkTableIds) {
                        SeaTunnelRow routedControl = new SeaTunnelRow(0);
                        routedControl.setTableId(sinkTableId);
                        routedControl.setOptions(new HashMap<>(row.getOptions()));
                        sinkHarness.processElement(
                                new StreamRecord<>(routedControl, recordTimestamp++));
                    }
                } else {
                    sinkHarness.processElement(new StreamRecord<>(row, recordTimestamp++));
                }
            }
        }

        private List<SeaTunnelRow> sinkValues() {
            return sinkHarness.extractOutputValues();
        }

        private ProtocolPipeline snapshotAndRestore(
                long checkpointId,
                CatalogTable startupCatalog,
                Function<CatalogTable, SeaTunnelTransform<SeaTunnelRow>> transformFactory)
                throws Exception {
            OperatorSubtaskState transformSnapshot =
                    transformHarness.snapshot(checkpointId, recordTimestamp++);
            OperatorSubtaskState sinkSnapshot =
                    sinkHarness.snapshot(checkpointId, recordTimestamp++);
            return new ProtocolPipeline(
                    startupCatalog,
                    transformFactory.apply(startupCatalog),
                    transformSnapshot,
                    sinkSnapshot);
        }

        @Override
        public void close() throws Exception {
            sinkHarness.close();
            transformHarness.close();
        }
    }
}
