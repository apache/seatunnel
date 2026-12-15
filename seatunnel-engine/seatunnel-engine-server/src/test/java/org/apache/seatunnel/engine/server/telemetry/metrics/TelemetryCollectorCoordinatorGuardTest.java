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

package org.apache.seatunnel.engine.server.telemetry.metrics;

import org.apache.seatunnel.engine.common.exception.SeaTunnelEngineException;
import org.apache.seatunnel.engine.common.exception.SeaTunnelEngineRetryableException;
import org.apache.seatunnel.engine.server.CoordinatorService;
import org.apache.seatunnel.engine.server.SeaTunnelServer;
import org.apache.seatunnel.engine.server.TaskExecutionService;
import org.apache.seatunnel.engine.server.observability.cluster.ClusterObservabilityService;
import org.apache.seatunnel.engine.server.resourcemanager.ResourceManager;
import org.apache.seatunnel.engine.server.telemetry.metrics.entity.JobCounter;
import org.apache.seatunnel.engine.server.telemetry.metrics.entity.ReportMetricsOperationStats;
import org.apache.seatunnel.engine.server.telemetry.metrics.entity.RequestSlotOperationStats;
import org.apache.seatunnel.engine.server.telemetry.metrics.entity.ThreadPoolStatus;
import org.apache.seatunnel.engine.server.telemetry.metrics.exports.ClusterMetricExports;
import org.apache.seatunnel.engine.server.telemetry.metrics.exports.JobMetricExports;
import org.apache.seatunnel.engine.server.telemetry.metrics.exports.JobThreadPoolStatusExports;
import org.apache.seatunnel.engine.server.telemetry.metrics.exports.ReportMetricsOperationExports;
import org.apache.seatunnel.engine.server.telemetry.metrics.exports.RequestSlotOperationExports;

import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.mockito.Mockito;

import com.hazelcast.cluster.Address;
import com.hazelcast.cluster.impl.MemberImpl;
import com.hazelcast.config.Config;
import com.hazelcast.instance.impl.HazelcastInstanceImpl;
import com.hazelcast.instance.impl.Node;
import com.hazelcast.internal.cluster.Versions;
import com.hazelcast.internal.cluster.impl.ClusterServiceImpl;
import com.hazelcast.internal.partition.InternalPartitionService;
import com.hazelcast.logging.ILogger;
import com.hazelcast.partition.PartitionService;
import com.hazelcast.spi.impl.NodeEngineImpl;
import com.hazelcast.version.MemberVersion;
import com.hazelcast.version.Version;
import io.prometheus.client.Collector;

import java.lang.reflect.Field;
import java.net.InetAddress;
import java.net.UnknownHostException;
import java.util.Arrays;
import java.util.Collections;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.stream.Collectors;

public class TelemetryCollectorCoordinatorGuardTest {

    private Node mockNode;
    private NodeEngineImpl mockNodeEngine;
    private SeaTunnelServer mockServer;
    private CoordinatorService mockCoordinatorService;
    private ClusterServiceImpl mockClusterService;
    private ILogger mockLogger;
    private ClusterObservabilityService mockClusterObservabilityService;
    private InternalPartitionService mockPartitionService;
    private PartitionService mockHazelcastPartitionService;
    private HazelcastInstanceImpl mockHazelcastInstance;

    @BeforeEach
    void setUp() throws UnknownHostException, NoSuchFieldException, IllegalAccessException {
        mockNode = Mockito.mock(Node.class);
        mockServer = Mockito.mock(SeaTunnelServer.class);
        mockCoordinatorService = Mockito.mock(CoordinatorService.class);
        mockClusterService = Mockito.mock(ClusterServiceImpl.class);
        mockLogger = Mockito.mock(ILogger.class);
        mockClusterObservabilityService = Mockito.mock(ClusterObservabilityService.class);
        mockPartitionService = Mockito.mock(InternalPartitionService.class);
        mockHazelcastPartitionService = Mockito.mock(PartitionService.class);

        mockNodeEngine = Mockito.mock(NodeEngineImpl.class);
        MemberImpl mockMember = Mockito.mock(MemberImpl.class);
        Config mockConfig = Mockito.mock(Config.class);
        mockHazelcastInstance = Mockito.mock(HazelcastInstanceImpl.class);

        Mockito.when(mockNode.getNodeEngine()).thenReturn(mockNodeEngine);
        Mockito.when(mockNodeEngine.getService(SeaTunnelServer.SERVICE_NAME))
                .thenReturn(mockServer);
        Mockito.when(mockNodeEngine.getLocalMember()).thenReturn(mockMember);
        Mockito.when(mockNodeEngine.getClusterService()).thenReturn(mockClusterService);
        Mockito.when(mockNode.getClusterService()).thenReturn(mockClusterService);
        Mockito.when(mockNode.getLogger(Mockito.any(Class.class))).thenReturn(mockLogger);
        Mockito.when(mockNode.getConfig()).thenReturn(mockConfig);
        Mockito.when(mockNode.getPartitionService()).thenReturn(mockPartitionService);
        Mockito.when(mockConfig.getClusterName()).thenReturn("test-cluster");
        Mockito.when(mockHazelcastInstance.getPartitionService())
                .thenReturn(mockHazelcastPartitionService);

        // AbstractCollector.getLocalMember() reads Node.nodeEngine as a direct public field,
        // not via a getter, so we inject it via reflection.
        Field nodeEngineField = Node.class.getDeclaredField("nodeEngine");
        nodeEngineField.setAccessible(true);
        nodeEngineField.set(mockNode, mockNodeEngine);

        Field hazelcastInstanceField = Node.class.getDeclaredField("hazelcastInstance");
        hazelcastInstanceField.setAccessible(true);
        hazelcastInstanceField.set(mockNode, mockHazelcastInstance);

        InetAddress inetAddress = InetAddress.getByName("127.0.0.1");
        Mockito.when(mockMember.getInetAddress()).thenReturn(inetAddress);
        Mockito.when(mockMember.getPort()).thenReturn(5801);

        Mockito.when(mockServer.getCoordinatorService()).thenReturn(mockCoordinatorService);
        Mockito.when(mockServer.getClusterObservabilityService())
                .thenReturn(mockClusterObservabilityService);
        Mockito.when(mockClusterObservabilityService.snapshot())
                .thenReturn(
                        new ClusterObservabilityService.ClusterObservabilitySnapshot(
                                0L, 0L, 0L, 0L, 0L, 0L));
        Mockito.when(mockPartitionService.hasOnGoingMigration()).thenReturn(false);
        Mockito.when(mockHazelcastPartitionService.isClusterSafe()).thenReturn(true);

        // Default stubs for ClusterService — always needed because clusterTime() and nodeCount()
        // run unconditionally on every collect() call.
        Version clusterVersion =
                Version.of(
                        Versions.CURRENT_CLUSTER_VERSION.getMajor(),
                        Versions.CURRENT_CLUSTER_VERSION.getMinor());
        Mockito.when(mockClusterService.getClusterVersion()).thenReturn(clusterVersion);
        Mockito.when(mockClusterService.getMemberImpls()).thenReturn(Collections.emptyList());
        Mockito.when(mockClusterService.getClusterTime()).thenReturn(System.currentTimeMillis());
    }

    @Test
    void testJobMetricExportsReturnsEmptyWhenCoordinatorNotReady() throws UnknownHostException {
        stubSeparatedClusterWithLocalCoordinator();
        Mockito.when(mockServer.isCoordinatorActive()).thenReturn(false);

        JobMetricExports exports = new JobMetricExports(mockNode);
        List<Collector.MetricFamilySamples> result = exports.collect();

        Assertions.assertTrue(
                result.isEmpty(),
                "collect() must return empty when coordinator is not ready"
                        + " to avoid blocking Hazelcast operation threads");
        Mockito.verify(mockServer, Mockito.never()).getCoordinatorService();
    }

    @Test
    void testJobMetricExportsReturnsEmptyWhenCoordinatorBecomesUnavailable() {
        Mockito.when(mockNode.isMaster()).thenReturn(true);
        Mockito.when(mockServer.isCoordinatorActive()).thenReturn(true);
        Mockito.when(mockServer.getCoordinatorService())
                .thenThrow(new SeaTunnelEngineRetryableException("coordinator is starting"));

        JobMetricExports exports = new JobMetricExports(mockNode);
        List<Collector.MetricFamilySamples> result = exports.collect();

        Assertions.assertTrue(
                result.isEmpty(),
                "collect() must not fail a metrics scrape when the coordinator changes state");
    }

    @Test
    void testJobMetricExportsReturnsEmptyWhenNodeLosesMasterRole() {
        Mockito.when(mockNode.isMaster()).thenReturn(true);
        Mockito.when(mockServer.isCoordinatorActive()).thenReturn(true);
        Mockito.when(mockServer.getCoordinatorService())
                .thenThrow(new SeaTunnelEngineException("This is not a master node now."));

        JobMetricExports exports = new JobMetricExports(mockNode);
        List<Collector.MetricFamilySamples> result = exports.collect();

        Assertions.assertTrue(
                result.isEmpty(),
                "collect() must not fail a metrics scrape when the master changes");
    }

    @Test
    void testJobMetricExportsReturnsMetricsWhenCoordinatorReady() throws UnknownHostException {
        stubSeparatedClusterWithLocalCoordinator();
        Mockito.when(mockServer.isCoordinatorActive()).thenReturn(true);
        Mockito.when(mockCoordinatorService.getJobCountMetrics())
                .thenReturn(new JobCounter(0, 0, 0, 1, 0, 0, 0, 0, 0));

        JobMetricExports exports = new JobMetricExports(mockNode);
        List<Collector.MetricFamilySamples> result = exports.collect();

        Assertions.assertFalse(
                result.isEmpty(), "collect() must return metrics when coordinator is ready");
        Mockito.verify(mockCoordinatorService).getJobCountMetrics();
    }

    @Test
    void testJobMetricExportsReturnsEmptyWhenNotMaster() throws UnknownHostException {
        stubSeparatedClusterWithLocalWorker();

        JobMetricExports exports = new JobMetricExports(mockNode);
        List<Collector.MetricFamilySamples> result = exports.collect();

        Assertions.assertTrue(result.isEmpty(), "collect() must return empty on non-master node");
        Mockito.verify(mockServer, Mockito.never()).isCoordinatorActive();
    }

    @Test
    void testJobThreadPoolStatusExportsReturnsEmptyWhenCoordinatorNotReady()
            throws UnknownHostException {
        stubSeparatedClusterWithLocalCoordinator();
        Mockito.when(mockServer.isCoordinatorActive()).thenReturn(false);

        JobThreadPoolStatusExports exports = new JobThreadPoolStatusExports(mockNode);
        List<Collector.MetricFamilySamples> result = exports.collect();

        Assertions.assertTrue(
                result.isEmpty(),
                "collect() must return empty when coordinator is not ready"
                        + " to avoid blocking Hazelcast operation threads");
        Mockito.verify(mockServer, Mockito.never()).getThreadPoolStatusMetrics();
    }

    @Test
    void testJobThreadPoolStatusExportsReturnsMetricsWhenCoordinatorReady()
            throws UnknownHostException {
        stubSeparatedClusterWithLocalCoordinator();
        Mockito.when(mockServer.isCoordinatorActive()).thenReturn(true);
        ThreadPoolStatus status = new ThreadPoolStatus(1, 2, 10, 3, 100L, 110L, 0L, 0L);
        Mockito.when(mockServer.getThreadPoolStatusMetrics()).thenReturn(status);

        JobThreadPoolStatusExports exports = new JobThreadPoolStatusExports(mockNode);
        List<Collector.MetricFamilySamples> result = exports.collect();

        Assertions.assertFalse(
                result.isEmpty(), "collect() must return metrics when coordinator is ready");
        Mockito.verify(mockServer).getThreadPoolStatusMetrics();
    }

    @Test
    void testJobThreadPoolStatusExportsReturnsEmptyWhenNotMaster() throws UnknownHostException {
        stubSeparatedClusterWithLocalWorker();

        JobThreadPoolStatusExports exports = new JobThreadPoolStatusExports(mockNode);
        List<Collector.MetricFamilySamples> result = exports.collect();

        Assertions.assertTrue(result.isEmpty(), "collect() must return empty on non-master node");
        Mockito.verify(mockServer, Mockito.never()).isCoordinatorActive();
    }

    @Test
    void testReportMetricsOperationExportsReturnsEmptyWhenTaskExecutionServiceMissing() {
        Mockito.when(mockServer.getTaskExecutionService()).thenReturn(null);

        ReportMetricsOperationExports exports = new ReportMetricsOperationExports(mockNode);
        List<Collector.MetricFamilySamples> result = exports.collect();

        Assertions.assertTrue(
                result.isEmpty(),
                "collect() must return empty when task execution service is unavailable");
    }

    @Test
    void testReportMetricsOperationExportsReturnsMetricsWhenTaskExecutionServiceAvailable() {
        TaskExecutionService taskExecutionService = Mockito.mock(TaskExecutionService.class);
        Mockito.when(mockServer.getTaskExecutionService()).thenReturn(taskExecutionService);
        Mockito.when(taskExecutionService.getReportMetricsOperationStats())
                .thenReturn(new ReportMetricsOperationStats(3L, 1L, 1L, 9L, 15L, 27L));

        ReportMetricsOperationExports exports = new ReportMetricsOperationExports(mockNode);
        List<Collector.MetricFamilySamples> result = exports.collect();

        Assertions.assertFalse(
                result.isEmpty(),
                "collect() must return metrics when task execution service exists");
        Collector.MetricFamilySamples totalMetric =
                result.stream()
                        .filter(s -> "report_metrics_operation".equals(s.name))
                        .findFirst()
                        .orElse(null);
        Assertions.assertNotNull(totalMetric);
        Assertions.assertEquals(3, totalMetric.samples.size());
        assertMetricSample(totalMetric, "report_metrics_operation_total", "success", 3D);
        assertMetricSample(totalMetric, "report_metrics_operation_total", "failure", 1D);
        assertMetricSample(totalMetric, "report_metrics_operation_total", "interrupted", 1D);

        Collector.MetricFamilySamples payloadMetric =
                result.stream()
                        .filter(
                                s ->
                                        "report_metrics_operation_last_payload_task_count"
                                                .equals(s.name))
                        .findFirst()
                        .orElse(null);
        Assertions.assertNotNull(payloadMetric);
        assertSingleMetricSample(payloadMetric, 9D);

        Collector.MetricFamilySamples lastLatencyMetric =
                result.stream()
                        .filter(
                                s ->
                                        "report_metrics_operation_last_invocation_latency_ms"
                                                .equals(s.name))
                        .findFirst()
                        .orElse(null);
        Assertions.assertNotNull(lastLatencyMetric);
        assertSingleMetricSample(lastLatencyMetric, 15D);

        Collector.MetricFamilySamples maxLatencyMetric =
                result.stream()
                        .filter(
                                s ->
                                        "report_metrics_operation_max_invocation_latency_ms"
                                                .equals(s.name))
                        .findFirst()
                        .orElse(null);
        Assertions.assertNotNull(maxLatencyMetric);
        assertSingleMetricSample(maxLatencyMetric, 27D);
    }

    @Test
    void testRequestSlotOperationExportsReturnsEmptyWhenNotMaster() throws UnknownHostException {
        stubSeparatedClusterWithLocalWorker();

        RequestSlotOperationExports exports = new RequestSlotOperationExports(mockNode);
        List<Collector.MetricFamilySamples> result = exports.collect();

        Assertions.assertTrue(result.isEmpty(), "collect() must return empty on non-master node");
        Mockito.verify(mockServer, Mockito.never()).isCoordinatorActive();
    }

    @Test
    void testRequestSlotOperationExportsReturnsEmptyWhenCoordinatorNotReady()
            throws UnknownHostException {
        stubSeparatedClusterWithLocalCoordinator();
        Mockito.when(mockServer.isCoordinatorActive()).thenReturn(false);

        RequestSlotOperationExports exports = new RequestSlotOperationExports(mockNode);
        List<Collector.MetricFamilySamples> result = exports.collect();

        Assertions.assertTrue(
                result.isEmpty(),
                "collect() must return empty when coordinator is not ready"
                        + " to avoid initializing resource manager from scrape path");
        Mockito.verify(mockServer, Mockito.never()).getCoordinatorService();
    }

    @Test
    void testRequestSlotOperationExportsReturnsEmptyWhenCoordinatorBecomesUnavailable() {
        Mockito.when(mockNode.isMaster()).thenReturn(true);
        Mockito.when(mockServer.isCoordinatorActive()).thenReturn(true);
        Mockito.when(mockServer.getCoordinatorService())
                .thenThrow(new SeaTunnelEngineRetryableException("coordinator is starting"));

        RequestSlotOperationExports exports = new RequestSlotOperationExports(mockNode);
        List<Collector.MetricFamilySamples> result = exports.collect();

        Assertions.assertTrue(
                result.isEmpty(),
                "collect() must not fail a metrics scrape when the coordinator changes state");
    }

    @Test
    void testRequestSlotOperationExportsReturnsEmptyWhenNodeLosesMasterRole() {
        Mockito.when(mockNode.isMaster()).thenReturn(true);
        Mockito.when(mockServer.isCoordinatorActive()).thenReturn(true);
        Mockito.when(mockServer.getCoordinatorService())
                .thenThrow(new SeaTunnelEngineException("This is not a master node now."));

        RequestSlotOperationExports exports = new RequestSlotOperationExports(mockNode);
        List<Collector.MetricFamilySamples> result = exports.collect();

        Assertions.assertTrue(
                result.isEmpty(),
                "collect() must not fail a metrics scrape when the master changes");
    }

    @Test
    void testRequestSlotOperationExportsDoesNotInitializeResourceManager()
            throws UnknownHostException {
        stubSeparatedClusterWithLocalCoordinator();
        Mockito.when(mockServer.isCoordinatorActive()).thenReturn(true);

        RequestSlotOperationExports exports = new RequestSlotOperationExports(mockNode);
        List<Collector.MetricFamilySamples> result = exports.collect();

        Assertions.assertTrue(
                result.isEmpty(),
                "collect() must return empty when resource manager has not been initialized");
        Mockito.verify(mockCoordinatorService).getInitializedResourceManager();
        Mockito.verify(mockCoordinatorService, Mockito.never()).getResourceManager();
    }

    @Test
    void testRequestSlotOperationExportsReturnsMetricsWhenCoordinatorReady()
            throws UnknownHostException {
        stubSeparatedClusterWithLocalCoordinator();
        Mockito.when(mockServer.isCoordinatorActive()).thenReturn(true);
        ResourceManager resourceManager = Mockito.mock(ResourceManager.class);
        Mockito.when(mockCoordinatorService.getInitializedResourceManager())
                .thenReturn(resourceManager);
        Mockito.when(resourceManager.getRequestSlotOperationStats())
                .thenReturn(new RequestSlotOperationStats(4L, 2L, 1L, 18L, 44L));

        RequestSlotOperationExports exports = new RequestSlotOperationExports(mockNode);
        List<Collector.MetricFamilySamples> result = exports.collect();

        Assertions.assertFalse(
                result.isEmpty(), "collect() must return metrics when coordinator is ready");
        Collector.MetricFamilySamples totalMetric =
                result.stream()
                        .filter(s -> "request_slot_operation".equals(s.name))
                        .findFirst()
                        .orElse(null);
        Assertions.assertNotNull(totalMetric);
        Assertions.assertEquals(3, totalMetric.samples.size());
        assertMetricSample(totalMetric, "request_slot_operation_total", "success", 4D);
        assertMetricSample(totalMetric, "request_slot_operation_total", "no_slot", 2D);
        assertMetricSample(totalMetric, "request_slot_operation_total", "failure", 1D);

        Collector.MetricFamilySamples lastLatencyMetric =
                result.stream()
                        .filter(
                                s ->
                                        "request_slot_operation_last_invocation_latency_ms"
                                                .equals(s.name))
                        .findFirst()
                        .orElse(null);
        Assertions.assertNotNull(lastLatencyMetric);
        assertSingleMetricSample(lastLatencyMetric, 18D);

        Collector.MetricFamilySamples maxLatencyMetric =
                result.stream()
                        .filter(
                                s ->
                                        "request_slot_operation_max_invocation_latency_ms"
                                                .equals(s.name))
                        .findFirst()
                        .orElse(null);
        Assertions.assertNotNull(maxLatencyMetric);
        assertSingleMetricSample(maxLatencyMetric, 44D);
    }

    // -------------------------------------------------------------------------
    // ClusterMetricExports
    // -------------------------------------------------------------------------

    @Test
    void testClusterMetricExportsSkipsClusterInfoWhenMasterAddressNull() {
        Mockito.when(mockNodeEngine.getMasterAddress()).thenReturn(null);

        List<Collector.MetricFamilySamples> result = new ClusterMetricExports(mockNode).collect();

        boolean hasClusterInfo = result.stream().anyMatch(s -> "cluster_info".equals(s.name));
        Assertions.assertFalse(
                hasClusterInfo, "cluster_info must be skipped when master address is null");
    }

    @Test
    void testClusterMetricExportsIncludesClusterInfoWhenMasterAddressAvailable()
            throws UnknownHostException {
        Address coordinatorAddress = new Address("127.0.0.1", 5801);
        MemberImpl coordinatorMember = newMember(coordinatorAddress, false);
        Mockito.when(mockNodeEngine.getMasterAddress()).thenReturn(coordinatorAddress);
        Mockito.when(mockClusterService.getMember(coordinatorAddress))
                .thenReturn(coordinatorMember);

        List<Collector.MetricFamilySamples> result = new ClusterMetricExports(mockNode).collect();

        Collector.MetricFamilySamples clusterInfoMetric =
                result.stream().filter(s -> "cluster_info".equals(s.name)).findFirst().orElse(null);
        boolean hasClusterInfo = clusterInfoMetric != null;
        Assertions.assertTrue(
                hasClusterInfo, "cluster_info must be present when master address is available");
        Assertions.assertNotNull(clusterInfoMetric);
        Assertions.assertFalse(clusterInfoMetric.samples.isEmpty());

        Collector.MetricFamilySamples.Sample sample = clusterInfoMetric.samples.get(0);
        int masterLabelIndex = sample.labelNames.indexOf("master");
        Assertions.assertTrue(masterLabelIndex >= 0, "cluster_info must contain 'master' label");
        Assertions.assertEquals("127.0.0.1:5801", sample.labelValues.get(masterLabelIndex));
    }

    /**
     * Verifies that cluster telemetry reports the active coordinator when Hazelcast elects a lite
     * member as its raw master.
     */
    @Test
    void testClusterMetricExportsUsesActiveCoordinatorInsteadOfLiteMaster()
            throws UnknownHostException {
        stubSeparatedClusterWithLocalCoordinator();

        List<Collector.MetricFamilySamples> result = new ClusterMetricExports(mockNode).collect();

        Collector.MetricFamilySamples clusterInfoMetric =
                result.stream().filter(s -> "cluster_info".equals(s.name)).findFirst().orElse(null);
        Assertions.assertNotNull(clusterInfoMetric);
        Collector.MetricFamilySamples.Sample sample = clusterInfoMetric.samples.get(0);
        int masterLabelIndex = sample.labelNames.indexOf("master");
        Assertions.assertEquals("127.0.0.1:5802", sample.labelValues.get(masterLabelIndex));
    }

    @Test
    void testClusterMetricExportsSkipsClusterInfoAndLogsWarningWhenMasterAddressUnresolvable()
            throws UnknownHostException {
        Address mockAddress = Mockito.mock(Address.class);
        MemberImpl coordinatorMember = Mockito.mock(MemberImpl.class);
        Mockito.when(mockAddress.getInetAddress()).thenThrow(new UnknownHostException("mock"));
        Mockito.when(mockAddress.getPort()).thenReturn(5801);
        Mockito.when(mockNodeEngine.getMasterAddress()).thenReturn(mockAddress);
        Mockito.when(mockClusterService.getMember(mockAddress)).thenReturn(coordinatorMember);
        Mockito.when(coordinatorMember.isLiteMember()).thenReturn(false);

        List<Collector.MetricFamilySamples> result = new ClusterMetricExports(mockNode).collect();

        boolean hasClusterInfo = result.stream().anyMatch(s -> "cluster_info".equals(s.name));
        Assertions.assertFalse(
                hasClusterInfo,
                "cluster_info must be skipped when master address can't be resolved");
        Mockito.verify(mockLogger)
                .warning(
                        Mockito.eq("Skip cluster_info metric: unable to resolve master address"),
                        Mockito.any(UnknownHostException.class));
    }

    @Test
    void testClusterMetricExportsIncludesSeatunnelClusterHealthAndTopologyMetrics()
            throws UnknownHostException {
        Mockito.when(mockNode.isMaster()).thenReturn(true);
        Mockito.when(mockClusterService.getMasterAddress())
                .thenReturn(new Address("127.0.0.1", 5801));
        Mockito.when(mockClusterService.getMemberImpls())
                .thenReturn(Collections.singletonList(Mockito.mock(MemberImpl.class)));
        Mockito.when(mockPartitionService.hasOnGoingMigration()).thenReturn(true);
        Mockito.when(mockHazelcastPartitionService.isClusterSafe()).thenReturn(false);
        Mockito.when(mockClusterObservabilityService.snapshot())
                .thenReturn(
                        new ClusterObservabilityService.ClusterObservabilitySnapshot(
                                7L, 3L, 2L, 111L, 222L, 333L));

        List<Collector.MetricFamilySamples> result = new ClusterMetricExports(mockNode).collect();

        assertSingleClusterMetricSample(findMetric(result, "seatunnel_engine_cluster_safe"), 0D);
        assertSingleClusterMetricSample(
                findMetric(result, "seatunnel_engine_cluster_member_count"), 1D);
        assertSingleClusterMetricSample(
                findMetric(result, "seatunnel_engine_cluster_partition_migration_in_progress"), 1D);
        assertCounterClusterMetricSample(
                findMetric(result, "seatunnel_engine_cluster_master_change"),
                "seatunnel_engine_cluster_master_change_total",
                2D);
        assertCounterClusterMetricSample(
                findMetric(result, "seatunnel_engine_cluster_member_join"),
                "seatunnel_engine_cluster_member_join_total",
                7D);
        assertCounterClusterMetricSample(
                findMetric(result, "seatunnel_engine_cluster_member_leave"),
                "seatunnel_engine_cluster_member_leave_total",
                3D);
        assertSingleClusterMetricSample(
                findMetric(result, "seatunnel_engine_cluster_last_master_change_timestamp_ms"),
                333D);
        assertSingleClusterMetricSample(
                findMetric(result, "seatunnel_engine_cluster_last_member_join_timestamp_ms"), 111D);
        assertSingleClusterMetricSample(
                findMetric(result, "seatunnel_engine_cluster_last_member_leave_timestamp_ms"),
                222D);
    }

    /**
     * Covers the master gate in ClusterMetricExports.collect(): a non-master member must export
     * none of the seatunnel_engine_cluster_* families and must not trigger the cluster-wide safety
     * check or the topology snapshot, while the unconditional node_count metric is still exported.
     */
    @Test
    void testClusterMetricExportsSkipsSeatunnelClusterMetricsWhenNotMaster()
            throws UnknownHostException {
        Mockito.when(mockNode.isMaster()).thenReturn(false);
        Mockito.when(mockClusterService.getMasterAddress())
                .thenReturn(new Address("127.0.0.1", 5801));

        List<Collector.MetricFamilySamples> result = new ClusterMetricExports(mockNode).collect();

        List<String> clusterMetricNames =
                result.stream()
                        .map(s -> s.name)
                        .filter(name -> name.startsWith("seatunnel_engine_cluster_"))
                        .collect(Collectors.toList());
        Assertions.assertTrue(
                clusterMetricNames.isEmpty(),
                "non-master node must not export seatunnel_engine_cluster_* metrics but exported "
                        + clusterMetricNames);
        Assertions.assertNotNull(
                findMetric(result, "node_count"),
                "node_count must still be exported from every member");
        Mockito.verify(mockHazelcastPartitionService, Mockito.never()).isClusterSafe();
        Mockito.verify(mockClusterObservabilityService, Mockito.never()).snapshot();
    }

    /**
     * Covers the hazelcastInstance == null branch of ClusterMetricExports.resolveClusterSafe(): the
     * safe gauge must degrade to 0 instead of failing the scrape, and the remaining cluster health
     * metrics must still be exported.
     */
    @Test
    void testClusterMetricExportsReportsClusterUnsafeWhenHazelcastInstanceMissing()
            throws UnknownHostException, NoSuchFieldException, IllegalAccessException {
        Mockito.when(mockNode.isMaster()).thenReturn(true);
        Mockito.when(mockClusterService.getMasterAddress())
                .thenReturn(new Address("127.0.0.1", 5801));
        Field hazelcastInstanceField = Node.class.getDeclaredField("hazelcastInstance");
        hazelcastInstanceField.setAccessible(true);
        hazelcastInstanceField.set(mockNode, null);

        List<Collector.MetricFamilySamples> result = new ClusterMetricExports(mockNode).collect();

        assertSingleClusterMetricSample(findMetric(result, "seatunnel_engine_cluster_safe"), 0D);
        assertSingleClusterMetricSample(
                findMetric(result, "seatunnel_engine_cluster_partition_migration_in_progress"), 0D);
        Assertions.assertNotNull(findMetric(result, "seatunnel_engine_cluster_member_count"));
        Mockito.verify(mockHazelcastPartitionService, Mockito.never()).isClusterSafe();
    }

    /**
     * Covers the partitionService == null branch of ClusterMetricExports.resolveClusterSafe(): when
     * the Hazelcast instance exposes no PartitionService the safe gauge must degrade to 0 instead
     * of throwing, and the remaining cluster health metrics must still be exported.
     */
    @Test
    void testClusterMetricExportsReportsClusterUnsafeWhenPartitionServiceMissing()
            throws UnknownHostException {
        Mockito.when(mockNode.isMaster()).thenReturn(true);
        Mockito.when(mockClusterService.getMasterAddress())
                .thenReturn(new Address("127.0.0.1", 5801));
        Mockito.when(mockHazelcastInstance.getPartitionService()).thenReturn(null);

        List<Collector.MetricFamilySamples> result = new ClusterMetricExports(mockNode).collect();

        assertSingleClusterMetricSample(findMetric(result, "seatunnel_engine_cluster_safe"), 0D);
        Assertions.assertNotNull(findMetric(result, "seatunnel_engine_cluster_member_count"));
        Mockito.verify(mockHazelcastPartitionService, Mockito.never()).isClusterSafe();
    }

    private void assertMetricSample(
            Collector.MetricFamilySamples metricFamilySamples,
            String expectedSampleName,
            String result,
            double expectedValue) {
        Collector.MetricFamilySamples.Sample sample =
                metricFamilySamples.samples.stream()
                        .filter(
                                s -> {
                                    if (!expectedSampleName.equals(s.name)) {
                                        return false;
                                    }
                                    int resultLabelIndex = s.labelNames.indexOf("result");
                                    return resultLabelIndex >= 0
                                            && result.equals(s.labelValues.get(resultLabelIndex));
                                })
                        .findFirst()
                        .orElse(null);
        Assertions.assertNotNull(sample);
        assertAddressLabel(sample);
        Assertions.assertEquals(expectedValue, sample.value);
    }

    private void assertSingleMetricSample(
            Collector.MetricFamilySamples metricFamilySamples, double expectedValue) {
        Assertions.assertEquals(1, metricFamilySamples.samples.size());
        Collector.MetricFamilySamples.Sample sample = metricFamilySamples.samples.get(0);
        assertAddressLabel(sample);
        Assertions.assertEquals(expectedValue, sample.value);
    }

    private void assertSingleClusterMetricSample(
            Collector.MetricFamilySamples metricFamilySamples, double expectedValue) {
        Assertions.assertNotNull(metricFamilySamples);
        Assertions.assertEquals(1, metricFamilySamples.samples.size());
        Collector.MetricFamilySamples.Sample sample = metricFamilySamples.samples.get(0);
        assertClusterLabel(sample);
        Assertions.assertEquals(expectedValue, sample.value);
    }

    private void assertCounterClusterMetricSample(
            Collector.MetricFamilySamples metricFamilySamples,
            String expectedSampleName,
            double expectedValue) {
        Assertions.assertNotNull(metricFamilySamples);
        Assertions.assertEquals(1, metricFamilySamples.samples.size());
        Collector.MetricFamilySamples.Sample sample = metricFamilySamples.samples.get(0);
        Assertions.assertEquals(expectedSampleName, sample.name);
        assertClusterLabel(sample);
        Assertions.assertEquals(expectedValue, sample.value);
    }

    private void assertClusterLabel(Collector.MetricFamilySamples.Sample sample) {
        int clusterLabelIndex = sample.labelNames.indexOf("cluster");
        Assertions.assertTrue(clusterLabelIndex >= 0, "metric sample must contain 'cluster' label");
        Assertions.assertEquals("test-cluster", sample.labelValues.get(clusterLabelIndex));
    }

    private Collector.MetricFamilySamples findMetric(
            List<Collector.MetricFamilySamples> result, String name) {
        return result.stream().filter(s -> name.equals(s.name)).findFirst().orElse(null);
    }

    private void assertAddressLabel(Collector.MetricFamilySamples.Sample sample) {
        int addressLabelIndex = sample.labelNames.indexOf("address");
        Assertions.assertTrue(addressLabelIndex >= 0, "metric sample must contain 'address' label");
        Assertions.assertEquals("127.0.0.1:5801", sample.labelValues.get(addressLabelIndex));
    }

    /**
     * Simulates a separated deployment where Hazelcast mastership points to a lite worker, while
     * the local node is the non-lite SeaTunnel coordinator chosen by active-master resolution.
     */
    private void stubSeparatedClusterWithLocalCoordinator() throws UnknownHostException {
        Address workerAddress = new Address("127.0.0.1", 5801);
        Address coordinatorAddress = new Address("127.0.0.1", 5802);
        MemberImpl workerMember = newMember(workerAddress, true);
        MemberImpl coordinatorMember = newMember(coordinatorAddress, false);
        stubClusterMembership(coordinatorAddress, workerAddress, workerMember, coordinatorMember);
    }

    /**
     * Simulates a separated deployment where the local node is still the lite worker, so telemetry
     * collectors must not treat it as the active coordinator.
     */
    private void stubSeparatedClusterWithLocalWorker() throws UnknownHostException {
        Address workerAddress = new Address("127.0.0.1", 5801);
        Address coordinatorAddress = new Address("127.0.0.1", 5802);
        MemberImpl workerMember = newMember(workerAddress, true);
        MemberImpl coordinatorMember = newMember(coordinatorAddress, false);
        stubClusterMembership(workerAddress, workerAddress, workerMember, coordinatorMember);
    }

    private void stubClusterMembership(
            Address localAddress,
            Address hazelcastMasterAddress,
            MemberImpl hazelcastMasterMember,
            MemberImpl... members)
            throws UnknownHostException {
        Mockito.when(mockNodeEngine.getThisAddress()).thenReturn(localAddress);
        Mockito.when(mockNodeEngine.getMasterAddress()).thenReturn(hazelcastMasterAddress);
        Mockito.when(mockClusterService.getMember(hazelcastMasterAddress))
                .thenReturn(hazelcastMasterMember);
        Mockito.when(mockClusterService.getMembers())
                .thenReturn(new LinkedHashSet<>(Arrays.asList(members)));
    }

    private MemberImpl newMember(Address address, boolean liteMember) {
        return new MemberImpl.Builder(address)
                .version(MemberVersion.of(5, 1, 0))
                .liteMember(liteMember)
                .build();
    }
}
