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

import org.apache.seatunnel.engine.core.dag.logical.LogicalDag;
import org.apache.seatunnel.engine.core.job.JobImmutableInformation;
import org.apache.seatunnel.engine.core.job.JobInfo;
import org.apache.seatunnel.engine.server.AbstractSeaTunnelServerTest;
import org.apache.seatunnel.engine.server.TestUtils;

import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

import com.hazelcast.internal.serialization.Data;
import com.hazelcast.internal.serialization.InternalSerializationService;
import com.hazelcast.spi.impl.NodeEngineImpl;

import java.io.IOException;
import java.util.Collections;

import static org.junit.jupiter.api.Assertions.assertEquals;

/**
 * The overview fast path reads jobName straight from the JobImmutableInformation buffer. It must
 * stay field-aligned with {@code JobImmutableInformation#writeData}: a misaligned read turns the
 * readString length prefix into mid-payload bytes, and for large jobs (multi-pipeline, multi-table
 * payloads of several MB) megabytes of raw serialized content come back as the job name.
 *
 * <p>The tests call {@link JobInfoService#readJobBasicInfoPrefix} directly, so no full
 * deserialization fallback can hide a misaligned read.
 */
public class JobInfoServiceDecodeJobBasicInfoTest
        extends AbstractSeaTunnelServerTest<JobInfoServiceDecodeJobBasicInfoTest> {

    @Test
    void prefixReaderDecodesNameAndCreateTimeFromLargePayload() throws Exception {
        Fixture fixture = largeJobInfoFixture();

        // No fallback path here: a misaligned prefix read throws or returns garbage, so this test
        // fails against the old reader instead of being rescued by full deserialization.
        JobInfoService.JobBasicInfo basicInfo =
                JobInfoService.readJobBasicInfoPrefix(serializationService(), fixture.data);

        assertEquals(fixture.jobName, basicInfo.getJobName());
        assertEquals(fixture.createTime, basicInfo.getCreateTime());
    }

    @Test
    void decodeJobBasicInfoReadsTheLargePayloadPrefix() throws Exception {
        Fixture fixture = largeJobInfoFixture();
        JobInfo jobInfo = new JobInfo(0L, fixture.data);

        JobInfoService service = new JobInfoService((NodeEngineImpl) nodeEngine);
        JobInfoService.JobBasicInfo basicInfo = service.decodeJobBasicInfo(jobInfo);

        Assertions.assertNotNull(basicInfo);
        assertEquals(fixture.jobName, basicInfo.getJobName());
        assertEquals(fixture.createTime, basicInfo.getCreateTime());
    }

    /** The prefix reader only supports the current identified JobImmutableInformation header. */
    @Test
    void prefixReaderRejectsAForeignSerializationHeader() {
        Data foreign = serializationService().toData("not-a-job-immutable-information");
        Assertions.assertThrows(
                IOException.class,
                () -> JobInfoService.readJobBasicInfoPrefix(serializationService(), foreign));
    }

    /**
     * Builds the payload before serialization: the vertex and JAR lists stay consistent, so the
     * stored Data really is multi-MB. The crafted job id keeps the historical one-byte misread
     * in-bounds, which is what turned the job name into megabytes of serialized content (#13273).
     */
    private Fixture largeJobInfoFixture() {
        InternalSerializationService serializationService = serializationService();
        long jobId = 0x12340000100000L;
        String jobName = "U8-视图-large-payload-" + jobId;
        LogicalDag logicalDag =
                TestUtils.createTestLogicalPlan(
                        "stream_fake_to_inmemory_with_sleep.conf", jobName, jobId);
        JobImmutableInformation information =
                new JobImmutableInformation(
                        jobId,
                        jobName,
                        false,
                        serializationService,
                        logicalDag,
                        Collections.emptyList(),
                        Collections.emptyList());

        // Pad before serialization, like a few-hundred-pipeline job. writeData iterates both lists
        // in lockstep, so the JAR metadata has to grow with the vertex data.
        Data padding = serializationService.toData(new byte[8 * 1024 * 1024]);
        information.getLogicalVertexDataList().add(padding);
        information.getLogicalVertexJarsList().add(Collections.emptySet());

        Data data = serializationService.toData(information);
        Assertions.assertTrue(
                data.dataSize() >= 8 * 1024 * 1024,
                "fixture must serialize as a multi-MB payload, was " + data.dataSize() + " bytes");
        return new Fixture(data, jobName, information.getCreateTime());
    }

    private InternalSerializationService serializationService() {
        return (InternalSerializationService) nodeEngine.getSerializationService();
    }

    private static final class Fixture {
        private final Data data;
        private final String jobName;
        private final long createTime;

        private Fixture(Data data, String jobName, long createTime) {
            this.data = data;
            this.jobName = jobName;
            this.createTime = createTime;
        }
    }
}
