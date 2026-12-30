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

package org.apache.seatunnel.engine.server.rest.service;

import org.apache.seatunnel.shade.com.typesafe.config.ConfigFactory;

import org.apache.seatunnel.api.common.metrics.JobMetrics;
import org.apache.seatunnel.engine.common.Constant;
import org.apache.seatunnel.engine.common.config.SeatunnelApplicationConfig;
import org.apache.seatunnel.engine.common.config.spec.ApplicationSpecification;
import org.apache.seatunnel.engine.common.job.JobStatus;
import org.apache.seatunnel.engine.common.runtime.DeployType;
import org.apache.seatunnel.engine.core.job.JobDAGInfo;
import org.apache.seatunnel.engine.core.job.JobInfo;
import org.apache.seatunnel.engine.core.serializable.JobDataSerializerHook;
import org.apache.seatunnel.engine.server.NodeExtension;
import org.apache.seatunnel.engine.server.SeaTunnelServer;
import org.apache.seatunnel.engine.server.master.JobHistoryService;
import org.apache.seatunnel.engine.server.resourcemanager.ResourceManagerDriver;
import org.apache.seatunnel.engine.server.resourcemanager.ResourceManagerFactory;
import org.apache.seatunnel.engine.server.rest.RestConstant;

import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import com.hazelcast.core.HazelcastInstance;
import com.hazelcast.instance.impl.Node;
import com.hazelcast.internal.json.JsonArray;
import com.hazelcast.internal.json.JsonObject;
import com.hazelcast.internal.nio.IOUtil;
import com.hazelcast.internal.serialization.InternalSerializationService;
import com.hazelcast.internal.serialization.impl.DefaultSerializationServiceBuilder;
import com.hazelcast.map.IMap;
import com.hazelcast.spi.impl.NodeEngineImpl;

import java.io.IOException;
import java.lang.reflect.Field;
import java.lang.reflect.Method;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;

import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

class JobInfoServiceNullSafetyTest {

    private final Long jobId = 1L;

    private JobInfoService jobInfoService;
    private NodeEngineImpl nodeEngine;
    private HazelcastInstance hazelcastInstance;
    private InternalSerializationService serializationService;

    private IMap<Object, Object> runningJobInfoMap;
    private IMap<Object, Object> finishedJobStateMap;
    private IMap<Object, Object> finishedJobMetricsMap;
    private IMap<Object, Object> finishedJobVertexInfoMap;

    @BeforeEach
    void setUp() {
        nodeEngine = mock(NodeEngineImpl.class);
        hazelcastInstance = mock(HazelcastInstance.class);
        serializationService =
                (InternalSerializationService) new DefaultSerializationServiceBuilder().build();

        runningJobInfoMap = mock(IMap.class);
        finishedJobStateMap = mock(IMap.class);
        finishedJobMetricsMap = mock(IMap.class);
        finishedJobVertexInfoMap = mock(IMap.class);

        when(nodeEngine.getHazelcastInstance()).thenReturn(hazelcastInstance);
        when(nodeEngine.getSerializationService()).thenReturn(serializationService);
        when(hazelcastInstance.getMap(Constant.IMAP_RUNNING_JOB_INFO))
                .thenReturn(runningJobInfoMap);
        when(hazelcastInstance.getMap(Constant.IMAP_FINISHED_JOB_STATE))
                .thenReturn(finishedJobStateMap);
        when(hazelcastInstance.getMap(Constant.IMAP_FINISHED_JOB_METRICS))
                .thenReturn(finishedJobMetricsMap);
        when(hazelcastInstance.getMap(Constant.IMAP_FINISHED_JOB_VERTEX_INFO))
                .thenReturn(finishedJobVertexInfoMap);

        jobInfoService = new JobInfoService(nodeEngine);
    }

    @Test
    void shouldDecodeLegacyJobImmutableInformationInFastPath() throws Exception {
        long createTime = 123456L;
        JobInfo jobInfo =
                new JobInfo(
                        1L,
                        serializationService.toData(
                                new LegacyJobImmutableInformation(jobId, createTime)));

        Object basicInfo = invokeDecodeJobBasicInfo(jobInfo);

        Assertions.assertNotNull(basicInfo);
        Assertions.assertEquals("legacy-job", getFieldValue(basicInfo, "jobName"));
        Assertions.assertEquals(createTime, getFieldValue(basicInfo, "createTime"));
    }

    /**
     * A paged request must pay the per-job metrics and DAG lookups for the rows it returns, not for
     * every retained job. Verifying the lookup count is the point of the test: asserting only on
     * the returned JSON would still pass if the whole listing were built and then sliced.
     */
    @Test
    void shouldApplyPageBeforePerJobLookups() {
        List<Object> storedStates = new ArrayList<>();
        for (int index = 0; index < 25; index++) {
            storedStates.add(buildJobState((long) index, 1000L, 2000L + index));
        }
        when(finishedJobStateMap.values()).thenReturn(storedStates);
        when(finishedJobMetricsMap.getOrDefault(any(), any())).thenReturn(JobMetrics.empty());
        when(finishedJobVertexInfoMap.get(any())).thenReturn(null);

        JobInfoService.JobPage page = jobInfoService.getJobsByStateJson("", 0, 10);

        Assertions.assertEquals(10, page.getData().size());
        Assertions.assertEquals(25, page.getTotal(), "total must count matches before slicing");
        verify(finishedJobMetricsMap, times(10)).getOrDefault(any(), any());
        verify(finishedJobVertexInfoMap, times(10)).get(any());
    }

    /** Newest finish time first, so that paging over a growing history stays stable. */
    @Test
    void shouldReturnNewestFinishedJobsFirst() {
        List<Object> storedStates = new ArrayList<>();
        for (int index = 0; index < 5; index++) {
            storedStates.add(buildJobState((long) index, 1000L, 2000L + index));
        }
        when(finishedJobStateMap.values()).thenReturn(storedStates);
        when(finishedJobMetricsMap.getOrDefault(any(), any())).thenReturn(JobMetrics.empty());
        when(finishedJobVertexInfoMap.get(any())).thenReturn(null);

        JobInfoService.JobPage page = jobInfoService.getJobsByStateJson("", 0, 2);

        Assertions.assertEquals(2, page.getData().size());
        Assertions.assertEquals(
                "4", page.getData().get(0).asObject().getString(RestConstant.JOB_ID, null));
        Assertions.assertEquals(
                "3", page.getData().get(1).asObject().getString(RestConstant.JOB_ID, null));
    }

    private JobHistoryService.JobState buildJobState(Long jobId, Long startTime, Long finishTime) {
        return new JobHistoryService.JobState(
                jobId,
                "test-job",
                JobStatus.FAILED,
                System.currentTimeMillis(),
                startTime,
                finishTime,
                Collections.emptyMap(),
                null);
    }

    @Test
    void shouldReturnFinishedPayloadWithEmptyMetricsWhenMetricsAreMissing() {
        JobHistoryService.JobState jobState = buildJobState(jobId, 1000L, 2000L);

        when(runningJobInfoMap.get(jobId)).thenReturn(null);
        when(finishedJobStateMap.get(jobId)).thenReturn(jobState);
        when(finishedJobMetricsMap.get(jobId)).thenReturn(null);

        JsonObject result = jobInfoService.getJobInfoJson(jobId);

        Assertions.assertNotNull(result);
        Assertions.assertEquals(jobId.toString(), result.getString(RestConstant.JOB_ID, null));
        Assertions.assertNull(result.get(RestConstant.FOUND));
    }

    @Test
    void shouldReturnFinishedJobInfoWhenFinishedStateAndMetricsExist() {
        JobHistoryService.JobState jobState = buildJobState(jobId, 1000L, 2000L);

        JobMetrics jobMetrics = mock(JobMetrics.class);
        when(jobMetrics.toJsonString()).thenReturn("{}");

        JobDAGInfo dagInfo = mock(JobDAGInfo.class);
        JsonObject dagJson = new JsonObject().add("key", "value");
        when(dagInfo.toJsonObject()).thenReturn(dagJson);

        when(runningJobInfoMap.get(jobId)).thenReturn(null);
        when(finishedJobStateMap.get(jobId)).thenReturn(jobState);
        when(finishedJobMetricsMap.get(jobId)).thenReturn(jobMetrics);
        when(finishedJobVertexInfoMap.get(jobId)).thenReturn(dagInfo);

        JsonObject result = jobInfoService.getJobInfoJson(jobId);

        Assertions.assertNotNull(result);
        Assertions.assertEquals(jobId.toString(), result.getString(RestConstant.JOB_ID, null));
        Assertions.assertEquals(dagJson.toString(), result.get(RestConstant.JOB_DAG).toString());
        Assertions.assertNull(result.get(RestConstant.FOUND));
    }

    @Test
    void shouldMarkUnknownJobAsNotFound() {
        when(runningJobInfoMap.get(jobId)).thenReturn(null);
        when(finishedJobStateMap.get(jobId)).thenReturn(null);
        when(finishedJobMetricsMap.get(jobId)).thenReturn(null);

        JsonObject result = jobInfoService.getJobInfoJson(jobId);

        Assertions.assertNotNull(result);
        Assertions.assertEquals(jobId.toString(), result.getString(RestConstant.JOB_ID, null));
        Assertions.assertFalse(result.getBoolean(RestConstant.FOUND, true));
        Assertions.assertNull(result.get(RestConstant.JOB_STATUS));
    }

    @Test
    void shouldNotAddFoundMarkerToRunningJobPayload() {
        JobInfo runningJob = mock(JobInfo.class);
        when(runningJobInfoMap.get(jobId)).thenReturn(runningJob);
        // The full running payload depends on the coordinator and DAG subsystems; stub only the
        // conversion so the test can assert that the running branch adds no marker of its own.
        JobInfoService service =
                new JobInfoService(nodeEngine) {
                    @Override
                    protected JsonObject convertToJson(JobInfo jobInfo, long id) {
                        return new JsonObject()
                                .add(RestConstant.JOB_ID, String.valueOf(id))
                                .add(RestConstant.JOB_STATUS, JobStatus.RUNNING.name());
                    }
                };

        JsonObject result = service.getJobInfoJson(jobId);

        Assertions.assertEquals(
                JobStatus.RUNNING.name(), result.getString(RestConstant.JOB_STATUS, null));
        Assertions.assertNull(result.get(RestConstant.FOUND));
    }

    @Test
    void shouldListFinishedJobsWhenFinishTimeMetricsOrDagAreMissing() {
        Long jobWithFinishTime = 2L;
        JobHistoryService.JobState missingFinishTime = buildJobState(jobId, 1000L, null);
        JobHistoryService.JobState completed = buildJobState(jobWithFinishTime, 1000L, 2000L);

        when(finishedJobStateMap.values())
                .thenReturn((java.util.Collection) Arrays.asList(missingFinishTime, completed));
        when(finishedJobMetricsMap.getOrDefault(jobId, JobMetrics.empty())).thenReturn(null);
        when(finishedJobMetricsMap.getOrDefault(jobWithFinishTime, JobMetrics.empty()))
                .thenThrow(new RuntimeException("metrics unavailable"));
        when(finishedJobVertexInfoMap.get(jobId))
                .thenThrow(new RuntimeException("dag unavailable"));
        when(finishedJobVertexInfoMap.get(jobWithFinishTime)).thenReturn(null);

        JsonArray result = jobInfoService.getJobsByStateJson("");

        Assertions.assertEquals(2, result.size());
        Assertions.assertEquals(
                jobWithFinishTime.toString(),
                result.get(0).asObject().getString(RestConstant.JOB_ID, null));
        Assertions.assertEquals(
                jobId.toString(), result.get(1).asObject().getString(RestConstant.JOB_ID, null));
    }

    @Test
    void standaloneFactoryDoesNotEnableApplicationMode() {
        Assertions.assertFalse(new ResourceManagerFactory().isApplicationMode());
    }

    @Test
    void shouldRejectRestJobSubmissionsOnApplicationWorker() {
        // Workers know the deployment type but do not receive the master's job or driver.
        assertRestJobSubmissionsRejected(
                new ResourceManagerFactory(DeployType.KUBERNETES, null, null, null));
    }

    @Test
    void shouldRejectRestJobSubmissionsOnApplicationMaster() {
        ApplicationSpecification specification =
                SeatunnelApplicationConfig.parse(
                        "env { job.mode = BATCH }", Collections.emptyMap());
        ResourceManagerFactory applicationFactory =
                new ResourceManagerFactory(
                        DeployType.KUBERNETES,
                        "app-1",
                        specification,
                        mock(ResourceManagerDriver.class));
        assertRestJobSubmissionsRejected(applicationFactory);
    }

    private void assertRestJobSubmissionsRejected(ResourceManagerFactory applicationFactory) {
        Assertions.assertTrue(applicationFactory.isApplicationMode());

        Node node = mock(Node.class);
        NodeExtension nodeExtension = mock(NodeExtension.class);
        SeaTunnelServer seaTunnelServer = mock(SeaTunnelServer.class);
        when(nodeEngine.getNode()).thenReturn(node);
        when(node.getNodeExtension()).thenReturn(nodeExtension);
        when(nodeExtension.getSeaTunnelServer()).thenReturn(seaTunnelServer);
        when(seaTunnelServer.getResourceManagerFactory()).thenReturn(applicationFactory);

        String hoconJob =
                "env { job.mode = BATCH }\n"
                        + "source { FakeSource {} }\n"
                        + "sink { Console {} }\n";
        IllegalArgumentException singleFailure =
                Assertions.assertThrows(
                        IllegalArgumentException.class,
                        () ->
                                jobInfoService.submitJob(
                                        Collections.singletonMap(
                                                RestConstant.CONFIG_FORMAT, "hocon"),
                                        hoconJob.getBytes(StandardCharsets.UTF_8)));
        Assertions.assertTrue(
                singleFailure.getMessage().contains("Application Mode"),
                singleFailure.getMessage());

        IllegalArgumentException uploadFailure =
                Assertions.assertThrows(
                        IllegalArgumentException.class,
                        () ->
                                jobInfoService.submitJob(
                                        Collections.emptyMap(),
                                        ConfigFactory.parseString(hoconJob)));
        Assertions.assertTrue(
                uploadFailure.getMessage().contains("Application Mode"),
                uploadFailure.getMessage());

        String batchJobs =
                "[{\"params\":{\"jobName\":\"batch-job\"},\"env\":{\"job.mode\":\"BATCH\"},"
                        + "\"source\":[{\"plugin_name\":\"FakeSource\"}],"
                        + "\"sink\":[{\"plugin_name\":\"Console\"}]}]";
        IllegalArgumentException batchFailure =
                Assertions.assertThrows(
                        IllegalArgumentException.class,
                        () ->
                                jobInfoService.submitJobs(
                                        batchJobs.getBytes(StandardCharsets.UTF_8)));
        Assertions.assertTrue(
                batchFailure.getMessage().contains("Application Mode"), batchFailure.getMessage());

        verify(seaTunnelServer, never()).getCoordinatorService();
    }

    private Object invokeDecodeJobBasicInfo(JobInfo jobInfo) throws Exception {
        Method method = JobInfoService.class.getDeclaredMethod("decodeJobBasicInfo", JobInfo.class);
        method.setAccessible(true);
        return method.invoke(jobInfoService, jobInfo);
    }

    private Object getFieldValue(Object target, String fieldName) throws Exception {
        Field field = target.getClass().getDeclaredField(fieldName);
        field.setAccessible(true);
        return field.get(target);
    }

    private static final class LegacyJobImmutableInformation
            implements com.hazelcast.nio.serialization.IdentifiedDataSerializable {

        private final long jobId;
        private final long createTime;

        private LegacyJobImmutableInformation(long jobId, long createTime) {
            this.jobId = jobId;
            this.createTime = createTime;
        }

        @Override
        public int getFactoryId() {
            return JobDataSerializerHook.FACTORY_ID;
        }

        @Override
        public int getClassId() {
            return JobDataSerializerHook.JOB_IMMUTABLE_INFORMATION;
        }

        @Override
        public void writeData(com.hazelcast.nio.ObjectDataOutput out) throws IOException {
            out.writeLong(jobId);
            out.writeString("legacy-job");
            out.writeBoolean(true);
            out.writeLong(createTime);
            out.writeInt(0);
            IOUtil.writeData(out, null);
            out.writeObject(null);
            out.writeObject(null);
            out.writeObject(null);
        }

        @Override
        public void readData(com.hazelcast.nio.ObjectDataInput in) {
            throw new UnsupportedOperationException("write-only test fixture");
        }
    }
}
