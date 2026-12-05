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

import org.apache.seatunnel.shade.com.fasterxml.jackson.databind.node.ArrayNode;
import org.apache.seatunnel.shade.com.fasterxml.jackson.databind.node.ObjectNode;

import org.apache.seatunnel.api.common.metrics.JobMetrics;
import org.apache.seatunnel.common.utils.JsonUtils;
import org.apache.seatunnel.engine.common.job.JobStatus;
import org.apache.seatunnel.engine.core.job.JobDAGInfo;
import org.apache.seatunnel.engine.core.job.JobGraphInfo;
import org.apache.seatunnel.engine.core.job.JobInfo;
import org.apache.seatunnel.engine.core.job.JobRegistration;
import org.apache.seatunnel.engine.core.serializable.JobDataSerializerHook;
import org.apache.seatunnel.engine.server.common.statestore.EngineStateStores;
import org.apache.seatunnel.engine.server.master.JobHistory.JobState;
import org.apache.seatunnel.engine.server.master.JobHistoryService;
import org.apache.seatunnel.engine.server.master.JobStatusCountAggregator;
import org.apache.seatunnel.engine.server.rest.RestConstant;
import org.apache.seatunnel.engine.server.rest.service.hazelcast.HazelcastRestJobGateway;
import org.apache.seatunnel.engine.store.JobStateStore;
import org.apache.seatunnel.engine.store.hazelcast.HazelcastFinishedJobStateStore;
import org.apache.seatunnel.engine.store.hazelcast.HazelcastFinishedJobStore;
import org.apache.seatunnel.engine.store.hazelcast.HazelcastJobInfoStateStore;

import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import com.hazelcast.internal.nio.IOUtil;
import com.hazelcast.internal.serialization.InternalSerializationService;
import com.hazelcast.internal.serialization.impl.DefaultSerializationServiceBuilder;
import com.hazelcast.map.IMap;
import com.hazelcast.spi.impl.NodeEngineImpl;

import java.io.IOException;
import java.lang.reflect.Field;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;

import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.doReturn;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.spy;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

class JobInfoServiceNullSafetyTest {

    private final Long jobId = 1L;

    private JobInfoService jobInfoService;
    private NodeEngineImpl nodeEngine;
    private InternalSerializationService serializationService;
    private EngineStateStores stateStores;

    private IMap<Long, JobRegistration> runningJobInfoMap;
    private IMap<Long, JobState> finishedJobStateMap;
    private IMap<Long, JobMetrics> finishedJobMetricsMap;
    private IMap<Long, JobGraphInfo> finishedJobVertexInfoMap;

    @BeforeEach
    @SuppressWarnings("unchecked")
    void setUp() {
        nodeEngine = mock(NodeEngineImpl.class);
        serializationService =
                (InternalSerializationService) new DefaultSerializationServiceBuilder().build();

        runningJobInfoMap = mock(IMap.class);
        finishedJobStateMap = mock(IMap.class);
        finishedJobMetricsMap = mock(IMap.class);
        finishedJobVertexInfoMap = mock(IMap.class);

        when(nodeEngine.getSerializationService()).thenReturn(serializationService);

        stateStores = mock(EngineStateStores.class);
        when(stateStores.jobInfoStateStore())
                .thenReturn(new HazelcastJobInfoStateStore<>(runningJobInfoMap));
        when(stateStores.jobStateStore()).thenReturn(mock(JobStateStore.class));
        when(stateStores.finishedJobStateStore())
                .thenReturn(
                        new HazelcastFinishedJobStateStore<>(
                                finishedJobStateMap, JobStatusCountAggregator::new));
        when(stateStores.finishedJobMetricsStore())
                .thenReturn(new HazelcastFinishedJobStore<>(finishedJobMetricsMap));
        when(stateStores.finishedJobDAGInfoStore())
                .thenReturn(new HazelcastFinishedJobStore<>(finishedJobVertexInfoMap));

        jobInfoService = newService();
    }

    private JobInfoService newService() {
        JobInfoService service = spy(new JobInfoService(new HazelcastRestJobGateway(nodeEngine)));
        doReturn(stateStores).when(service).stateStores();
        return service;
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
        List<JobState> storedStates = new ArrayList<>();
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
        List<JobState> storedStates = new ArrayList<>();
        for (int index = 0; index < 5; index++) {
            storedStates.add(buildJobState((long) index, 1000L, 2000L + index));
        }
        when(finishedJobStateMap.values()).thenReturn(storedStates);
        when(finishedJobMetricsMap.getOrDefault(any(), any())).thenReturn(JobMetrics.empty());
        when(finishedJobVertexInfoMap.get(any())).thenReturn(null);

        JobInfoService.JobPage page = jobInfoService.getJobsByStateJson("", 0, 2);

        Assertions.assertEquals(2, page.getData().size());
        Assertions.assertEquals(
                "4", ((ObjectNode) page.getData().get(0)).path(RestConstant.JOB_ID).asText(null));
        Assertions.assertEquals(
                "3", ((ObjectNode) page.getData().get(1)).path(RestConstant.JOB_ID).asText(null));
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

        ObjectNode result = jobInfoService.getJobInfoJson(jobId);

        Assertions.assertNotNull(result);
        Assertions.assertEquals(jobId.toString(), result.path(RestConstant.JOB_ID).asText(null));
        Assertions.assertNull(result.get(RestConstant.FOUND));
    }

    @Test
    void shouldReturnFinishedJobInfoWhenFinishedStateAndMetricsExist() {
        JobHistoryService.JobState jobState = buildJobState(jobId, 1000L, 2000L);

        JobMetrics jobMetrics = mock(JobMetrics.class);
        when(jobMetrics.toJsonString()).thenReturn("{}");

        JobDAGInfo dagInfo = mock(JobDAGInfo.class);
        ObjectNode dagJson = JsonUtils.createObjectNode();
        dagJson.put("key", "value");
        when(dagInfo.toJsonNode()).thenReturn(dagJson);

        when(runningJobInfoMap.get(jobId)).thenReturn(null);
        when(finishedJobStateMap.get(jobId)).thenReturn(jobState);
        when(finishedJobMetricsMap.get(jobId)).thenReturn(jobMetrics);
        when(finishedJobVertexInfoMap.get(jobId)).thenReturn(dagInfo);

        ObjectNode result = jobInfoService.getJobInfoJson(jobId);

        Assertions.assertNotNull(result);
        Assertions.assertEquals(jobId.toString(), result.path(RestConstant.JOB_ID).asText(null));
        Assertions.assertEquals(dagJson.toString(), result.get(RestConstant.JOB_DAG).toString());
        Assertions.assertNull(result.get(RestConstant.FOUND));
    }

    @Test
    void shouldMarkUnknownJobAsNotFound() {
        when(runningJobInfoMap.get(jobId)).thenReturn(null);
        when(finishedJobStateMap.get(jobId)).thenReturn(null);
        when(finishedJobMetricsMap.get(jobId)).thenReturn(null);

        ObjectNode result = jobInfoService.getJobInfoJson(jobId);

        Assertions.assertNotNull(result);
        Assertions.assertEquals(jobId.toString(), result.path(RestConstant.JOB_ID).asText(null));
        Assertions.assertFalse(result.path(RestConstant.FOUND).asBoolean(true));
        Assertions.assertNull(result.get(RestConstant.JOB_STATUS));
    }

    @Test
    void shouldNotAddFoundMarkerToRunningJobPayload() {
        JobInfo runningJob = mock(JobInfo.class);
        when(runningJobInfoMap.get(jobId)).thenReturn(runningJob);
        // The full running payload depends on the coordinator and DAG subsystems; stub only the
        // conversion so the test can assert that the running branch adds no marker of its own.
        JobInfoService service =
                spy(
                        new JobInfoService(new HazelcastRestJobGateway(nodeEngine)) {
                            @Override
                            protected ObjectNode convertToJson(JobRegistration jobInfo, long id) {
                                ObjectNode result = JsonUtils.createObjectNode();
                                result.put(RestConstant.JOB_ID, String.valueOf(id));
                                result.put(RestConstant.JOB_STATUS, JobStatus.RUNNING.name());
                                return result;
                            }
                        });
        doReturn(stateStores).when(service).stateStores();

        ObjectNode result = service.getJobInfoJson(jobId);

        Assertions.assertEquals(
                JobStatus.RUNNING.name(), result.path(RestConstant.JOB_STATUS).asText(null));
        Assertions.assertNull(result.get(RestConstant.FOUND));
    }

    @Test
    void shouldListFinishedJobsWhenFinishTimeMetricsOrDagAreMissing() {
        Long jobWithFinishTime = 2L;
        JobHistoryService.JobState missingFinishTime = buildJobState(jobId, 1000L, null);
        JobHistoryService.JobState completed = buildJobState(jobWithFinishTime, 1000L, 2000L);

        when(finishedJobStateMap.values()).thenReturn(Arrays.asList(missingFinishTime, completed));
        when(finishedJobMetricsMap.getOrDefault(jobId, JobMetrics.empty())).thenReturn(null);
        when(finishedJobMetricsMap.getOrDefault(jobWithFinishTime, JobMetrics.empty()))
                .thenThrow(new RuntimeException("metrics unavailable"));
        when(finishedJobVertexInfoMap.get(jobId))
                .thenThrow(new RuntimeException("dag unavailable"));
        when(finishedJobVertexInfoMap.get(jobWithFinishTime)).thenReturn(null);

        ArrayNode result = jobInfoService.getJobsByStateJson("");

        Assertions.assertEquals(2, result.size());
        Assertions.assertEquals(
                jobWithFinishTime.toString(),
                ((ObjectNode) result.get(0)).path(RestConstant.JOB_ID).asText(null));
        Assertions.assertEquals(
                jobId.toString(),
                ((ObjectNode) result.get(1)).path(RestConstant.JOB_ID).asText(null));
    }

    private Object invokeDecodeJobBasicInfo(JobInfo jobInfo) throws Exception {
        return new HazelcastRestJobGateway(nodeEngine).header(jobInfo);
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
