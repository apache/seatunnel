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
import org.apache.seatunnel.api.table.type.SeaTunnelRow;
import org.apache.seatunnel.api.transform.SeaTunnelFlatMapTransform;
import org.apache.seatunnel.api.transform.SeaTunnelMapTransform;
import org.apache.seatunnel.transform.exception.TransformCommonErrorCode;
import org.apache.seatunnel.transform.exception.TransformException;
import org.apache.seatunnel.transform.metadata.MetadataMultiCatalogTransform;
import org.apache.seatunnel.transform.sql.SQLMultiCatalogFlatMapTransform;
import org.apache.seatunnel.translation.flink.schema.BroadcastSchemaSinkOperator;
import org.apache.seatunnel.translation.flink.schema.SchemaEvolutionControlMessage;

import org.apache.flink.api.common.ExecutionConfig;
import org.apache.flink.api.common.functions.RuntimeContext;
import org.apache.flink.api.common.functions.util.ListCollector;
import org.apache.flink.api.common.state.ListState;
import org.apache.flink.api.common.state.ListStateDescriptor;
import org.apache.flink.api.common.state.OperatorStateStore;
import org.apache.flink.api.common.state.State;
import org.apache.flink.api.common.state.StateDescriptor;
import org.apache.flink.api.common.state.ValueState;
import org.apache.flink.api.common.state.ValueStateDescriptor;
import org.apache.flink.api.common.typeinfo.TypeInformation;
import org.apache.flink.api.common.typeutils.TypeSerializer;
import org.apache.flink.configuration.Configuration;
import org.apache.flink.core.memory.DataInputDeserializer;
import org.apache.flink.core.memory.DataOutputSerializer;
import org.apache.flink.runtime.execution.SuppressRestartsException;
import org.apache.flink.runtime.state.FunctionInitializationContext;
import org.apache.flink.runtime.state.FunctionSnapshotContext;
import org.apache.flink.runtime.state.StateInitializationContext;
import org.apache.flink.streaming.api.datastream.DataStream;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.flink.streaming.api.functions.sink.SinkFunction;
import org.apache.flink.streaming.api.graph.StreamEdge;
import org.apache.flink.streaming.api.graph.StreamGraph;
import org.apache.flink.streaming.api.graph.StreamNode;
import org.apache.flink.streaming.api.operators.AbstractStreamOperator;
import org.apache.flink.streaming.api.operators.Output;
import org.apache.flink.streaming.api.operators.StreamOperatorStateHandler;
import org.apache.flink.streaming.runtime.partitioner.KeyGroupStreamPartitioner;
import org.apache.flink.streaming.runtime.streamrecord.StreamRecord;

import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;
import org.mockito.Mockito;

import java.lang.reflect.Field;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

class TransformExecuteProcessorTest {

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

    private static final String FIRST_SCHEMA_CHANGE_ID = "producer-1#1";
    private static final String SECOND_SCHEMA_CHANGE_ID = "producer-1#2";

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
        SqlProtocolPipeline pipeline = new SqlProtocolPipeline(initialInput, query);

        pipeline.processData(0, new Object[] {1, "13812345678", 10});
        assertEquals(1, pipeline.sinkOutput.size());
        assertArrayEquals(
                new Object[] {1, "138****", 10}, pipeline.sinkOutput.get(0).getValue().getFields());

        CatalogTable afterAdd = productsTable(BasicType.INT_TYPE, true);
        AlterTableAddColumnEvent addNotes =
                AlterTableAddColumnEvent.add(
                        initialInput.getTableId(),
                        PhysicalColumn.of("notes", BasicType.STRING_TYPE, 64L, true, null, null));
        addNotes.setChangeAfter(afterAdd);
        pipeline.processControl(1, addNotes);
        pipeline.processData(1, new Object[] {2, "13987654321", 20, "ignored-note"});

        assertEquals(2, pipeline.sinkOutput.size());
        assertNull(sinkSchemaEvent(pipeline.sinkOutput.get(1)));
        assertArrayEquals(
                new Object[] {2, "139****", 20}, pipeline.sinkOutput.get(1).getValue().getFields());

        CatalogTable afterModify = productsTable(BasicType.LONG_TYPE, true);
        AlterTableModifyColumnEvent modifyWeight =
                AlterTableModifyColumnEvent.modify(
                        initialInput.getTableId(),
                        PhysicalColumn.of("weight", BasicType.LONG_TYPE, 20L, true, null, null));
        modifyWeight.setChangeAfter(afterModify);
        pipeline.processControl(2, modifyWeight);
        pipeline.processData(2, new Object[] {3, "13600001111", 3000000000L, "still-ignored"});

        assertEquals(4, pipeline.sinkOutput.size());
        SchemaChangeEvent sinkModify = sinkSchemaEvent(pipeline.sinkOutput.get(2));
        assertInstanceOf(AlterTableModifyColumnEvent.class, sinkModify);
        assertEquals(
                "item_weight", ((AlterTableModifyColumnEvent) sinkModify).getColumn().getName());
        assertEquals(
                BasicType.LONG_TYPE,
                ((AlterTableModifyColumnEvent) sinkModify).getColumn().getDataType());
        assertArrayEquals(
                new Object[] {3, "136****", 3000000000L},
                pipeline.sinkOutput.get(3).getValue().getFields());

        SqlProtocolPipeline restored = pipeline.restore();
        restored.processData(2, new Object[] {4, "13799998888", 4000000000L, "post-restore"});

        assertEquals(2, restored.sinkOutput.size());
        assertInstanceOf(
                RestoreTableSchemaEvent.class, sinkSchemaEvent(restored.sinkOutput.get(0)));
        assertArrayEquals(
                new Object[] {4, "137****", 4000000000L},
                restored.sinkOutput.get(1).getValue().getFields());

        restored.processControl(3, new RestoreTableSchemaEvent(afterModify));
        restored.processData(3, new Object[] {5, "13511112222", 5000000000L, "post-restore-2"});
        assertEquals(4, restored.sinkOutput.size());
        assertInstanceOf(
                RestoreTableSchemaEvent.class, sinkSchemaEvent(restored.sinkOutput.get(2)));
        assertArrayEquals(
                new Object[] {5, "135****", 5000000000L},
                restored.sinkOutput.get(3).getValue().getFields());

        AlterTableDropColumnEvent dropPhone =
                new AlterTableDropColumnEvent(initialInput.getTableId(), "phone");
        SuppressRestartsException failure =
                assertThrows(
                        SuppressRestartsException.class,
                        () -> restored.processControl(4, dropPhone));
        TransformException cause = assertInstanceOf(TransformException.class, failure.getCause());
        assertEquals(
                TransformCommonErrorCode.SQL_SCHEMA_CHANGE_INCOMPATIBLE,
                cause.getSeaTunnelErrorCode());
    }

    @Test
    void testSqlStarProjectionPropagatesAddColumnAndSurvivesRestore() throws Exception {
        CatalogTable initialInput = productsTable(BasicType.INT_TYPE, false);
        SqlProtocolPipeline pipeline =
                new SqlProtocolPipeline(initialInput, "SELECT * FROM products");

        CatalogTable afterAdd = productsTable(BasicType.INT_TYPE, true);
        AlterTableAddColumnEvent addNotes =
                AlterTableAddColumnEvent.add(
                        initialInput.getTableId(),
                        PhysicalColumn.of("notes", BasicType.STRING_TYPE, 64L, true, null, null));
        addNotes.setChangeAfter(afterAdd);

        pipeline.processControl(1, addNotes);
        pipeline.processData(1, new Object[] {1, "13800000000", 10, "hello"});

        assertEquals(2, pipeline.sinkOutput.size());
        assertInstanceOf(
                AlterTableAddColumnEvent.class, sinkSchemaEvent(pipeline.sinkOutput.get(0)));
        assertArrayEquals(
                new Object[] {1, "13800000000", 10, "hello"},
                pipeline.sinkOutput.get(1).getValue().getFields());

        SqlProtocolPipeline restored = pipeline.restore();
        restored.processData(1, new Object[] {2, "13900000000", 20, "world"});

        assertEquals(2, restored.sinkOutput.size());
        assertInstanceOf(
                RestoreTableSchemaEvent.class, sinkSchemaEvent(restored.sinkOutput.get(0)));
        assertArrayEquals(
                new Object[] {2, "13900000000", 20, "world"},
                restored.sinkOutput.get(1).getValue().getFields());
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
        SQLMultiCatalogFlatMapTransform sqlTransform =
                new SQLMultiCatalogFlatMapTransform(
                        Arrays.asList(tableA.copy(), tableB.copy()),
                        ReadonlyConfig.fromMap(configMap));

        Map<String, SchemaEvolutionTransformFunction.TableSchemaState> stateByKey = new HashMap<>();
        String[] currentKey = new String[1];
        SchemaEvolutionTransformFunction function =
                createKeyedFunction(
                        sqlTransform,
                        Arrays.asList(tableA.copy(), tableB.copy()),
                        stateByKey,
                        currentKey);

        List<SeaTunnelRow> emitted = new ArrayList<>();
        currentKey[0] = keyB;
        function.flatMap(rowB, new ListCollector<>(emitted));
        assertEquals(1, emitted.size());
        assertEquals(keyB, emitted.get(0).getTableId());
        assertEquals(
                "producer#1", SchemaEvolutionControlMessage.requiredSchemaChangeId(emitted.get(0)));

        currentKey[0] = keyA;
        function.flatMap(controlA, new ListCollector<>(emitted));
        function.flatMap(controlA, new ListCollector<>(emitted));
        assertEquals(2, emitted.size());
        assertTrue(SchemaEvolutionControlMessage.isSchemaBroadcast(emitted.get(1)));

        SeaTunnelRow rowA = new SeaTunnelRow(new Object[] {2, "13900000000", 20, "new-note"});
        rowA.setTableId(keyA);
        SchemaEvolutionControlMessage.requireSchemaChange(rowA, "producer#1");
        function.flatMap(rowA, new ListCollector<>(emitted));
        assertEquals(3, emitted.size());
        assertArrayEquals(
                new Object[] {2, "13900000000", 20, "new-note"}, emitted.get(2).getFields());
    }

    @Test
    void testKeyedMapTransformCopiesTableIdWhenOutputRowOmitsIt() throws Exception {
        CatalogTable tableA = productsTable("products_a", BasicType.INT_TYPE, false);
        String keyA = tableA.getTablePath().toString();
        Map<String, SchemaEvolutionTransformFunction.TableSchemaState> stateByKey = new HashMap<>();
        String[] currentKey = new String[] {keyA};

        SchemaEvolutionTransformFunction function =
                createKeyedFunction(
                        new TestingMapTransform(false),
                        Collections.singletonList(tableA),
                        stateByKey,
                        currentKey);

        SeaTunnelRow input = new SeaTunnelRow(new Object[] {"before"});
        input.setTableId(keyA);
        SchemaEvolutionControlMessage.requireSchemaChange(input, FIRST_SCHEMA_CHANGE_ID);
        List<SeaTunnelRow> output = new ArrayList<>();
        function.flatMap(input, new ListCollector<>(output));

        assertEquals(1, output.size());
        assertEquals(keyA, output.get(0).getTableId());
        assertEquals(
                FIRST_SCHEMA_CHANGE_ID,
                SchemaEvolutionControlMessage.requiredSchemaChangeId(output.get(0)));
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
        String[] currentKey = new String[] {keyA};

        Map<String, SchemaEvolutionTransformFunction.TableSchemaState> metaStates = new HashMap<>();
        List<CatalogTable> metaBaseline = new ArrayList<>();
        SchemaEvolutionTransformFunction metaFunction =
                createKeyedFunction(
                        metadataTransform,
                        sourceTables,
                        metaStates,
                        metaBaseline,
                        false,
                        currentKey);

        Map<String, SchemaEvolutionTransformFunction.TableSchemaState> sqlStates = new HashMap<>();
        List<CatalogTable> sqlBaseline = new ArrayList<>();
        SchemaEvolutionTransformFunction sqlFunction =
                createKeyedFunction(
                        sqlTransform,
                        Arrays.asList(
                                metadataProduced.get(0).copy(), metadataProduced.get(1).copy()),
                        sqlStates,
                        sqlBaseline,
                        false,
                        currentKey);

        SeaTunnelRow rowBeforeAdd = new SeaTunnelRow(new Object[] {1, "13812345678", 10});
        rowBeforeAdd.setTableId(keyA);
        List<SeaTunnelRow> afterMetaBefore = new ArrayList<>();
        metaFunction.flatMap(rowBeforeAdd, new ListCollector<>(afterMetaBefore));
        List<SeaTunnelRow> projectedBefore = new ArrayList<>();
        sqlFunction.flatMap(afterMetaBefore.get(0), new ListCollector<>(projectedBefore));
        assertArrayEquals(new Object[] {1, "products"}, projectedBefore.get(0).getFields());

        AlterTableAddColumnEvent addNotes =
                AlterTableAddColumnEvent.add(
                        tableA.getTableId(),
                        PhysicalColumn.of("notes", BasicType.STRING_TYPE, 64L, true, null, null));
        addNotes.setChangeAfter(productsTable("products", BasicType.INT_TYPE, true));
        List<SeaTunnelRow> metaControlOut = new ArrayList<>();
        metaFunction.flatMap(broadcastControl(1, addNotes), new ListCollector<>(metaControlOut));
        List<SeaTunnelRow> sqlControlOut = new ArrayList<>();
        sqlFunction.flatMap(metaControlOut.get(0), new ListCollector<>(sqlControlOut));
        assertTrue(SchemaEvolutionControlMessage.isFilteredSchemaChange(sqlControlOut.get(0)));

        SeaTunnelRow rowAfterAdd =
                new SeaTunnelRow(new Object[] {2, "13987654321", 20, "unprojected-note"});
        rowAfterAdd.setTableId(keyA);
        SchemaEvolutionControlMessage.requireSchemaChange(rowAfterAdd, "producer#1");
        List<SeaTunnelRow> afterMetaPostAdd = new ArrayList<>();
        metaFunction.flatMap(rowAfterAdd, new ListCollector<>(afterMetaPostAdd));
        List<SeaTunnelRow> projectedPostAdd = new ArrayList<>();
        sqlFunction.flatMap(afterMetaPostAdd.get(0), new ListCollector<>(projectedPostAdd));
        assertArrayEquals(new Object[] {2, "products"}, projectedPostAdd.get(0).getFields());

        currentKey[0] = keyB;
        SeaTunnelRow orderRow = new SeaTunnelRow(new Object[] {9, "13600000000", 5});
        orderRow.setTableId(keyB);
        List<SeaTunnelRow> orderAfterMeta = new ArrayList<>();
        metaFunction.flatMap(orderRow, new ListCollector<>(orderAfterMeta));
        List<SeaTunnelRow> orderAfterSql = new ArrayList<>();
        sqlFunction.flatMap(orderAfterMeta.get(0), new ListCollector<>(orderAfterSql));
        assertArrayEquals(
                new Object[] {9, "13600000000", 5, "orders"}, orderAfterSql.get(0).getFields());

        currentKey[0] = keyA;
        FunctionSnapshotContext snapshotContext = mock(FunctionSnapshotContext.class);
        metaFunction.snapshotState(snapshotContext);
        sqlFunction.snapshotState(snapshotContext);

        MetadataMultiCatalogTransform restoredMetaTransform =
                new MetadataMultiCatalogTransform(
                        Arrays.asList(tableA.copy(), tableB.copy()),
                        ReadonlyConfig.fromMap(metadataConfig));
        List<CatalogTable> freshMetaProduced = restoredMetaTransform.getProducedCatalogTables();
        SQLMultiCatalogFlatMapTransform restoredSqlTransform =
                new SQLMultiCatalogFlatMapTransform(
                        Arrays.asList(
                                freshMetaProduced.get(0).copy(), freshMetaProduced.get(1).copy()),
                        ReadonlyConfig.fromMap(sqlConfig));

        Map<String, SchemaEvolutionTransformFunction.TableSchemaState> restoredMetaStates =
                copyTransformStates(metaStates);
        Map<String, SchemaEvolutionTransformFunction.TableSchemaState> restoredSqlStates =
                copyTransformStates(sqlStates);
        SchemaEvolutionTransformFunction restoredMetaFunction =
                createKeyedFunction(
                        restoredMetaTransform,
                        Arrays.asList(tableA.copy(), tableB.copy()),
                        restoredMetaStates,
                        copyCatalogTables(metaBaseline),
                        true,
                        currentKey);
        SchemaEvolutionTransformFunction restoredSqlFunction =
                createKeyedFunction(
                        restoredSqlTransform,
                        Arrays.asList(
                                freshMetaProduced.get(0).copy(), freshMetaProduced.get(1).copy()),
                        restoredSqlStates,
                        copyCatalogTables(sqlBaseline),
                        true,
                        currentKey);

        SeaTunnelRow rowAfterRestore =
                new SeaTunnelRow(new Object[] {3, "13700001111", 30, "restored-note"});
        rowAfterRestore.setTableId(keyA);
        SchemaEvolutionControlMessage.requireSchemaChange(rowAfterRestore, "producer#1");
        List<SeaTunnelRow> afterRestoredMeta = new ArrayList<>();
        restoredMetaFunction.flatMap(rowAfterRestore, new ListCollector<>(afterRestoredMeta));
        List<SeaTunnelRow> projectedAfterRestore = new ArrayList<>();
        restoredSqlFunction.flatMap(
                afterRestoredMeta.get(0), new ListCollector<>(projectedAfterRestore));
        assertArrayEquals(new Object[] {3, "products"}, projectedAfterRestore.get(0).getFields());
    }

    @Test
    void testResubmitWithChangedStartupCatalogReplaysFirstPendingDropAfterPriorDataAndWithoutData()
            throws Exception {
        CatalogTable preDropCatalog = productsTable(BasicType.INT_TYPE, true);
        CatalogTable postDropCatalog = productsTable(BasicType.INT_TYPE, false);
        String query = "SELECT id FROM products";

        SqlProtocolPipeline withPriorData = new SqlProtocolPipeline(preDropCatalog, query);
        withPriorData.processData(0, new Object[] {1, "13800000000", 10, "initial-note"});
        assertEquals(1, withPriorData.sinkOutput.size());
        assertArrayEquals(new Object[] {1}, withPriorData.sinkOutput.get(0).getValue().getFields());

        SqlProtocolPipeline restoredWithPriorData =
                withPriorData.restoreWithStartupCatalog(postDropCatalog);
        AlterTableDropColumnEvent dropNotes =
                new AlterTableDropColumnEvent(preDropCatalog.getTableId(), "notes");
        dropNotes.setChangeAfter(postDropCatalog.copy());
        restoredWithPriorData.processControl(1, dropNotes);
        restoredWithPriorData.processData(1, new Object[] {2, "13900000000", 20});

        assertEquals(1, restoredWithPriorData.sinkOutput.size());
        assertArrayEquals(
                new Object[] {2}, restoredWithPriorData.sinkOutput.get(0).getValue().getFields());

        SqlProtocolPipeline withoutPriorData = new SqlProtocolPipeline(preDropCatalog, query);
        SqlProtocolPipeline restoredWithoutPriorData =
                withoutPriorData.restoreWithStartupCatalog(postDropCatalog);
        AlterTableDropColumnEvent firstDropWithoutData =
                new AlterTableDropColumnEvent(preDropCatalog.getTableId(), "notes");
        firstDropWithoutData.setChangeAfter(postDropCatalog.copy());
        restoredWithoutPriorData.processControl(1, firstDropWithoutData);
        restoredWithoutPriorData.processData(1, new Object[] {5, "13500000000", 50});

        assertEquals(1, restoredWithoutPriorData.sinkOutput.size());
        assertArrayEquals(
                new Object[] {5},
                restoredWithoutPriorData.sinkOutput.get(0).getValue().getFields());
    }

    private static CatalogTable productsTable(
            org.apache.seatunnel.api.table.type.SeaTunnelDataType<?> weightType,
            boolean withNotes) {
        return productsTable("products", weightType, withNotes);
    }

    private static CatalogTable productsTable(
            String tableName,
            org.apache.seatunnel.api.table.type.SeaTunnelDataType<?> weightType,
            boolean withNotes) {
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

    private static SchemaEvolutionTransformFunction createKeyedFunction(
            org.apache.seatunnel.api.transform.SeaTunnelTransform<SeaTunnelRow> transform,
            List<CatalogTable> inputTables,
            Map<String, SchemaEvolutionTransformFunction.TableSchemaState> states,
            String[] currentKey)
            throws Exception {
        return createKeyedFunction(
                transform, inputTables, states, new ArrayList<>(), false, currentKey);
    }

    @SuppressWarnings("unchecked")
    private static SchemaEvolutionTransformFunction createKeyedFunction(
            org.apache.seatunnel.api.transform.SeaTunnelTransform<SeaTunnelRow> transform,
            List<CatalogTable> inputTables,
            Map<String, SchemaEvolutionTransformFunction.TableSchemaState> states,
            List<CatalogTable> operatorBaselineState,
            boolean restored,
            String[] currentKey)
            throws Exception {
        ValueState<SchemaEvolutionTransformFunction.TableSchemaState> stateHandle =
                mock(ValueState.class);
        when(stateHandle.value()).thenAnswer(call -> states.get(currentKey[0]));
        doAnswer(
                        call -> {
                            states.put(currentKey[0], call.getArgument(0));
                            return null;
                        })
                .when(stateHandle)
                .update(any());
        ListState<CatalogTable> baselineListState = mock(ListState.class);
        when(baselineListState.get()).thenAnswer(call -> new ArrayList<>(operatorBaselineState));
        doAnswer(
                        call -> {
                            operatorBaselineState.clear();
                            return null;
                        })
                .when(baselineListState)
                .clear();
        doAnswer(
                        call -> {
                            operatorBaselineState.add(call.getArgument(0));
                            return null;
                        })
                .when(baselineListState)
                .add(any());
        OperatorStateStore operatorStateStore = mock(OperatorStateStore.class);
        when(operatorStateStore.getUnionListState(any(ListStateDescriptor.class)))
                .thenReturn(baselineListState);
        FunctionInitializationContext initContext = mock(FunctionInitializationContext.class);
        when(initContext.isRestored()).thenReturn(restored);
        when(initContext.getOperatorStateStore()).thenReturn(operatorStateStore);

        RuntimeContext runtimeContext = mock(RuntimeContext.class);
        when(runtimeContext.getState(any(ValueStateDescriptor.class))).thenReturn(stateHandle);

        SchemaEvolutionTransformFunction function =
                new SchemaEvolutionTransformFunction(transform, inputTables);
        function.setRuntimeContext(runtimeContext);
        function.initializeState(initContext);
        function.open(new Configuration());
        return function;
    }

    private static Map<String, SchemaEvolutionTransformFunction.TableSchemaState>
            copyTransformStates(
                    Map<String, SchemaEvolutionTransformFunction.TableSchemaState> source)
                    throws Exception {
        Map<String, SchemaEvolutionTransformFunction.TableSchemaState> copy = new HashMap<>();
        for (Map.Entry<String, SchemaEvolutionTransformFunction.TableSchemaState> entry :
                source.entrySet()) {
            copy.put(
                    entry.getKey(),
                    checkpointCopy(
                            entry.getValue(),
                            SchemaEvolutionTransformFunction.TableSchemaState.class));
        }
        return copy;
    }

    private static List<CatalogTable> copyCatalogTables(List<CatalogTable> source)
            throws Exception {
        List<CatalogTable> copy = new ArrayList<>(source.size());
        for (CatalogTable table : source) {
            copy.add(checkpointCopy(table, CatalogTable.class));
        }
        return copy;
    }

    private static SchemaChangeEvent sinkSchemaEvent(StreamRecord<SeaTunnelRow> record) {
        Map<String, Object> options = record.getValue().getOptions();
        if (options == null) {
            return null;
        }
        return (SchemaChangeEvent) options.get(SchemaEvolutionControlMessage.SCHEMA_CHANGE_EVENT);
    }

    private static <T> T checkpointCopy(T value, Class<T> type) throws Exception {
        TypeSerializer<T> serializer =
                TypeInformation.of(type).createSerializer(new ExecutionConfig());
        DataOutputSerializer out = new DataOutputSerializer(512);
        serializer.serialize(value, out);
        return serializer.deserialize(new DataInputDeserializer(out.getCopyOfBuffer()));
    }

    @SuppressWarnings("unchecked")
    private static final class SqlProtocolPipeline {
        private final CatalogTable initialInput;
        private final String query;
        private final String tableKey;
        private final Map<String, SchemaEvolutionTransformFunction.TableSchemaState>
                transformStates;
        private final List<CatalogTable> transformBaselineTables;
        private final Map<String, BroadcastSchemaSinkOperator.TableState> sinkStates;
        private final Map<String, List<BroadcastSchemaSinkOperator.PendingRow>> sinkRows;
        private final List<StreamRecord<SeaTunnelRow>> sinkOutput = new ArrayList<>();
        private final SchemaEvolutionTransformFunction transformFunction;
        private final BroadcastSchemaSinkOperator sinkOperator;

        private SqlProtocolPipeline(CatalogTable initialInput, String query) throws Exception {
            this(
                    initialInput,
                    query,
                    new HashMap<>(),
                    new ArrayList<>(),
                    new HashMap<>(),
                    new HashMap<>(),
                    false);
        }

        private SqlProtocolPipeline(
                CatalogTable initialInput,
                String query,
                Map<String, SchemaEvolutionTransformFunction.TableSchemaState> transformStates,
                List<CatalogTable> transformBaselineTables,
                Map<String, BroadcastSchemaSinkOperator.TableState> sinkStates,
                Map<String, List<BroadcastSchemaSinkOperator.PendingRow>> sinkRows,
                boolean restored)
                throws Exception {
            this.initialInput = initialInput;
            this.query = query;
            this.tableKey = initialInput.getTablePath().toString();
            this.transformStates = transformStates;
            this.transformBaselineTables = transformBaselineTables;
            this.sinkStates = sinkStates;
            this.sinkRows = sinkRows;

            Map<String, Object> configMap = new HashMap<>();
            configMap.put("query", query);
            SQLMultiCatalogFlatMapTransform sqlTransform =
                    new SQLMultiCatalogFlatMapTransform(
                            Collections.singletonList(initialInput.copy()),
                            ReadonlyConfig.fromMap(configMap));
            List<CatalogTable> producedTables = sqlTransform.getProducedCatalogTables();

            this.transformFunction =
                    createKeyedFunction(
                            sqlTransform,
                            Collections.singletonList(initialInput.copy()),
                            this.transformStates,
                            this.transformBaselineTables,
                            restored,
                            new String[] {tableKey});
            this.sinkOperator = createSinkOperator(producedTables, this.sinkStates, this.sinkRows);
        }

        private BroadcastSchemaSinkOperator createSinkOperator(
                List<CatalogTable> sinkTables,
                Map<String, BroadcastSchemaSinkOperator.TableState> states,
                Map<String, List<BroadcastSchemaSinkOperator.PendingRow>> rows)
                throws Exception {
            ValueState<BroadcastSchemaSinkOperator.TableState> stateHandle = mock(ValueState.class);
            ListState<BroadcastSchemaSinkOperator.PendingRow> rowHandle = mock(ListState.class);
            when(stateHandle.value()).thenAnswer(call -> states.get(tableKey));
            doAnswer(
                            call -> {
                                states.put(tableKey, call.getArgument(0));
                                return null;
                            })
                    .when(stateHandle)
                    .update(any());
            when(rowHandle.get())
                    .thenAnswer(call -> rows.getOrDefault(tableKey, Collections.emptyList()));
            doAnswer(
                            call -> {
                                rows.computeIfAbsent(tableKey, k -> new ArrayList<>())
                                        .add(call.getArgument(0));
                                return null;
                            })
                    .when(rowHandle)
                    .add(any());
            doAnswer(
                            call -> {
                                rows.put(tableKey, new ArrayList<>(call.getArgument(0)));
                                return null;
                            })
                    .when(rowHandle)
                    .update(any());

            BroadcastSchemaSinkOperator op =
                    new BroadcastSchemaSinkOperator(sinkTables) {
                        @Override
                        public Object getCurrentKey() {
                            return tableKey;
                        }

                        @Override
                        protected <S extends State> S getPartitionedState(
                                StateDescriptor<S, ?> descriptor) {
                            if ("table-schema-progress".equals(descriptor.getName())) {
                                return (S) stateHandle;
                            }
                            if ("table-schema-pending-rows".equals(descriptor.getName())) {
                                return (S) rowHandle;
                            }
                            throw new IllegalArgumentException(descriptor.getName());
                        }
                    };
            Output<StreamRecord<SeaTunnelRow>> collector = mock(Output.class);
            doAnswer(
                            call -> {
                                sinkOutput.add(call.getArgument(0));
                                return null;
                            })
                    .when(collector)
                    .collect(any(StreamRecord.class));
            Field outputField = AbstractStreamOperator.class.getDeclaredField("output");
            outputField.setAccessible(true);
            outputField.set(op, collector);
            Field stateHandlerField = AbstractStreamOperator.class.getDeclaredField("stateHandler");
            stateHandlerField.setAccessible(true);
            stateHandlerField.set(op, mock(StreamOperatorStateHandler.class));
            op.initializeState(mock(StateInitializationContext.class));
            return op;
        }

        private void processControl(long sequence, SchemaChangeEvent event) throws Exception {
            SeaTunnelRow control = broadcastControl(sequence, event);
            List<SeaTunnelRow> emitted = new ArrayList<>();
            transformFunction.flatMap(control, new ListCollector<>(emitted));
            for (SeaTunnelRow row : emitted) {
                sinkOperator.processElement(new StreamRecord<>(row, sequence));
            }
        }

        private void processData(long requiredSequence, Object[] fields) throws Exception {
            SeaTunnelRow row = new SeaTunnelRow(fields);
            row.setTableId(tableKey);
            if (requiredSequence > 0) {
                SchemaEvolutionControlMessage.requireSchemaChange(
                        row, "producer#" + requiredSequence);
            }
            List<SeaTunnelRow> emitted = new ArrayList<>();
            transformFunction.flatMap(row, new ListCollector<>(emitted));
            for (SeaTunnelRow out : emitted) {
                sinkOperator.processElement(new StreamRecord<>(out, 100L));
            }
        }

        private SqlProtocolPipeline restore() throws Exception {
            return restoreWithStartupCatalog(initialInput);
        }

        private SqlProtocolPipeline restoreWithStartupCatalog(CatalogTable startupCatalog)
                throws Exception {
            transformFunction.snapshotState(mock(FunctionSnapshotContext.class));
            Map<String, SchemaEvolutionTransformFunction.TableSchemaState> copiedTransformStates =
                    copyTransformStates(transformStates);
            List<CatalogTable> copiedBaselineTables = copyCatalogTables(transformBaselineTables);
            Map<String, BroadcastSchemaSinkOperator.TableState> copiedSinkStates = new HashMap<>();
            for (Map.Entry<String, BroadcastSchemaSinkOperator.TableState> entry :
                    sinkStates.entrySet()) {
                copiedSinkStates.put(
                        entry.getKey(),
                        checkpointCopy(
                                entry.getValue(), BroadcastSchemaSinkOperator.TableState.class));
            }
            Map<String, List<BroadcastSchemaSinkOperator.PendingRow>> copiedSinkRows =
                    new HashMap<>();
            for (Map.Entry<String, List<BroadcastSchemaSinkOperator.PendingRow>> entry :
                    sinkRows.entrySet()) {
                List<BroadcastSchemaSinkOperator.PendingRow> copied = new ArrayList<>();
                for (BroadcastSchemaSinkOperator.PendingRow row : entry.getValue()) {
                    copied.add(checkpointCopy(row, BroadcastSchemaSinkOperator.PendingRow.class));
                }
                copiedSinkRows.put(entry.getKey(), copied);
            }
            return new SqlProtocolPipeline(
                    startupCatalog,
                    query,
                    copiedTransformStates,
                    copiedBaselineTables,
                    copiedSinkStates,
                    copiedSinkRows,
                    true);
        }
    }
}
