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

package org.apache.seatunnel.engine.server.common.statestore;

import org.apache.seatunnel.engine.common.Constant;
import org.apache.seatunnel.engine.server.JobDispatcher;
import org.apache.seatunnel.engine.server.dag.physical.PhysicalPlanBuilder;
import org.apache.seatunnel.engine.server.dag.physical.TaskGroupVertex;
import org.apache.seatunnel.engine.server.diagnostic.JobRuntimeDiagnostics;
import org.apache.seatunnel.engine.server.master.JobController;
import org.apache.seatunnel.engine.server.master.JobHistory;
import org.apache.seatunnel.engine.server.metrics.JobMetricAggregates;
import org.apache.seatunnel.engine.server.metrics.JobMetricsUtil;
import org.apache.seatunnel.engine.server.metrics.WorkerMetricQueries;
import org.apache.seatunnel.engine.server.observability.RealtimeJobMetrics;
import org.apache.seatunnel.engine.server.rest.service.JobInfoService;
import org.apache.seatunnel.engine.server.task.operation.GetMetricsOperation;
import org.apache.seatunnel.engine.server.task.operation.GetTaskGroupMetricsOperation;
import org.apache.seatunnel.engine.server.telemetry.metrics.AbstractCollector;
import org.apache.seatunnel.engine.server.telemetry.metrics.exports.EngineStateStoreLogicalMetricExports;
import org.apache.seatunnel.engine.server.telemetry.metrics.exports.EngineStateStoreMetricExports;
import org.apache.seatunnel.engine.server.telemetry.metrics.exports.JobMetricExports;
import org.apache.seatunnel.engine.server.telemetry.metrics.exports.JobThreadPoolStatusExports;
import org.apache.seatunnel.engine.server.telemetry.metrics.exports.ReportMetricsOperationExports;
import org.apache.seatunnel.engine.server.telemetry.metrics.exports.RequestSlotOperationExports;
import org.apache.seatunnel.engine.store.CheckpointControlStore;
import org.apache.seatunnel.engine.store.CleanupStateStore;
import org.apache.seatunnel.engine.store.ConnectorJarRefCountStore;
import org.apache.seatunnel.engine.store.FinishedJobStateStore;
import org.apache.seatunnel.engine.store.FinishedJobStore;
import org.apache.seatunnel.engine.store.JobInfoStateStore;
import org.apache.seatunnel.engine.store.JobStateStore;
import org.apache.seatunnel.engine.store.SlotProfileStateStore;
import org.apache.seatunnel.engine.store.StateTimestampStateStore;

import org.junit.jupiter.api.Test;

import java.io.IOException;
import java.io.InputStream;
import java.nio.charset.StandardCharsets;
import java.util.List;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;

class EngineStoreBoundaryTest {

    @Test
    void connectorSubmissionUsesDecodedArchivesAndReferenceOperations() throws IOException {
        for (Class<?> type :
                List.of(
                        org.apache.seatunnel.engine.server.service.jar.JobConnectorPackages.class,
                        org.apache.seatunnel.engine.server.service.jar
                                .SharedConnectorJarStorageStrategy.class,
                        EngineStateStoreLogicalMetricExports.class)) {
            assertNoReference(type, "com/hazelcast/");
            assertNoReference(type, "org/apache/seatunnel/engine/compat/hazelcast/");
            assertNoReference(type, "org/apache/seatunnel/engine/core/job/RefCount");
        }
    }

    @Test
    void engineStoreContractsDoNotLinkToHazelcast() throws IOException {
        for (Class<?> type :
                List.of(
                        EngineStateStores.class,
                        StateStore.class,
                        CleanupStateStore.class,
                        FinishedJobStore.class,
                        FinishedJobStateStore.class,
                        JobInfoStateStore.class,
                        JobStateStore.class,
                        StateTimestampStateStore.class,
                        SlotProfileStateStore.class,
                        ConnectorJarRefCountStore.class,
                        CheckpointControlStore.class)) {
            assertNoReference(type, "com/hazelcast/");
        }
    }

    @Test
    void jobManagementAndQueriesUseTheStoreApi() throws IOException {
        for (Class<?> type :
                List.of(
                        PhysicalPlanBuilder.class,
                        TaskGroupVertex.class,
                        JobHistory.class,
                        JobDispatcher.class,
                        JobController.class,
                        JobInfoService.class,
                        JobRuntimeDiagnostics.class,
                        RealtimeJobMetrics.class)) {
            assertNoReference(type, "com/hazelcast/map/IMap");
        }
        for (Class<?> type :
                List.of(
                        RealtimeJobMetrics.class,
                        JobMetricAggregates.class,
                        WorkerMetricQueries.class)) {
            assertNoReference(type, "com/hazelcast/");
            assertNoReference(type, "org/apache/seatunnel/engine/hazelcast/compat/");
        }
        for (Class<?> type :
                List.of(
                        JobMetricsUtil.class,
                        GetMetricsOperation.class,
                        GetTaskGroupMetricsOperation.class)) {
            assertNoReference(type, "com/hazelcast/internal/metrics/");
        }
    }

    @Test
    void historyAndPlanConstructionDoNotLinkToTheMemberProvider() throws IOException {
        assertNoReference(JobHistory.class, "com/hazelcast/");
        assertNoReference(PhysicalPlanBuilder.class, "com/hazelcast/");
        assertNoReference(TaskGroupVertex.class, "com/hazelcast/");
        assertNoReference(TaskGroupVertex.class, "/hazelcast/");
    }

    @Test
    void engineTelemetryScrapesAreIndependentOfProviderManagementApis() throws IOException {
        for (Class<?> type :
                List.of(
                        AbstractCollector.class,
                        EngineStateStoreMetricExports.class,
                        EngineStateStoreLogicalMetricExports.class,
                        JobMetricExports.class,
                        JobThreadPoolStatusExports.class,
                        ReportMetricsOperationExports.class,
                        RequestSlotOperationExports.class)) {
            assertNoReference(type, "com/hazelcast/");
        }
    }

    @Test
    void logicalStoresRetainTheir31PersistenceNames() throws ReflectiveOperationException {
        for (java.lang.reflect.Field field : Constant.class.getFields()) {
            if (field.getName().startsWith("IMAP_")) {
                String name = field.getName().substring("IMAP_".length());
                assertEquals(
                        field.get(null),
                        EngineStateStoreNames.class.getField(name).get(null),
                        name);
            }
        }
    }

    private static void assertNoReference(Class<?> type, String internalName) throws IOException {
        String resource = "/" + type.getName().replace('.', '/') + ".class";
        try (InputStream input = type.getResourceAsStream(resource)) {
            assertNotNull(input, resource);
            // Class constants contain internal names for descriptors and invocation targets.
            String bytecode = new String(input.readAllBytes(), StandardCharsets.ISO_8859_1);
            assertFalse(
                    bytecode.contains(internalName),
                    () -> type.getName() + " references " + internalName);
        }
        for (Class<?> nested : type.getDeclaredClasses()) {
            assertNoReference(nested, internalName);
        }
    }
}
