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

import org.apache.seatunnel.api.common.metrics.JobMetrics;
import org.apache.seatunnel.engine.common.Constant;
import org.apache.seatunnel.engine.common.job.JobStatus;
import org.apache.seatunnel.engine.core.job.JobDAGInfo;
import org.apache.seatunnel.engine.core.job.JobInfo;
import org.apache.seatunnel.engine.core.serializable.JobDataSerializerHook;
import org.apache.seatunnel.engine.server.CoordinatorService;
import org.apache.seatunnel.engine.server.SeaTunnelServer;
import org.apache.seatunnel.engine.server.master.JobHistoryService;
import org.apache.seatunnel.engine.server.rest.RestConstant;

import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.mockito.ArgumentCaptor;

import com.hazelcast.core.HazelcastInstance;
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
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.verifyNoMoreInteractions;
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
    void shouldCancelEachJobOnceAndReturnNumericIdsInRequestOrder() {
        CoordinatorService coordinator = mock(CoordinatorService.class);
        JobInfoService service = masterJobInfoService(coordinator);
        String body =
                "[{\"jobId\":2147483648},{\"jobId\":101},{\"jobId\":2147483649},"
                        + "{\"jobId\":2147483647},{\"jobId\":\"102\"}]";
        List<Long> expected = Arrays.asList(2147483648L, 101L, 2147483649L, 2147483647L, 102L);

        JsonArray response = service.stopJobs(body.getBytes(StandardCharsets.UTF_8));

        ArgumentCaptor<Long> ids = ArgumentCaptor.forClass(Long.class);
        verify(coordinator, times(expected.size())).cancelJob(ids.capture());
        Assertions.assertEquals(expected, ids.getAllValues());
        Assertions.assertEquals(expected.size(), response.size());
        for (int i = 0; i < expected.size(); i++) {
            Assertions.assertEquals(
                    expected.get(i), response.get(i).asObject().get(RestConstant.JOB_ID).asLong());
        }
    }

    @Test
    void shouldRespectStopOptionsAndKeepSingleJobIdAsString() {
        CoordinatorService coordinator = mock(CoordinatorService.class);
        JobInfoService service = masterJobInfoService(coordinator);
        String body =
                "[{\"jobId\":\"101\",\"isStopWithSavePoint\":true},"
                        + "{\"jobId\":102,\"force\":true,\"isStopWithSavePoint\":true}]";

        JsonArray response = service.stopJobs(body.getBytes(StandardCharsets.UTF_8));
        JsonObject single =
                service.stopJob("{\"jobId\":\"00103\"}".getBytes(StandardCharsets.UTF_8));

        verify(coordinator).savePoint(101L);
        verify(coordinator).stopJob(102L);
        verify(coordinator).cancelJob(103L);
        verifyNoMoreInteractions(coordinator);
        Assertions.assertEquals(101L, response.get(0).asObject().get(RestConstant.JOB_ID).asLong());
        Assertions.assertEquals(102L, response.get(1).asObject().get(RestConstant.JOB_ID).asLong());
        Assertions.assertEquals("00103", single.getString(RestConstant.JOB_ID, null));
    }

    private JobInfoService masterJobInfoService(CoordinatorService coordinator) {
        SeaTunnelServer server = mock(SeaTunnelServer.class);
        when(server.isMasterNode()).thenReturn(true);
        when(server.getCoordinatorService()).thenReturn(coordinator);
        return new JobInfoService(nodeEngine) {
            @Override
            protected SeaTunnelServer getSeaTunnelServer(boolean shouldBeMaster) {
                return server;
            }
        };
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
