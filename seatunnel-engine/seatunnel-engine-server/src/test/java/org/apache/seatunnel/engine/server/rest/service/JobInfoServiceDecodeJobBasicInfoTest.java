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
import org.apache.seatunnel.engine.server.AbstractSeaTunnelServerTest;
import org.apache.seatunnel.engine.server.TestUtils;

import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

import com.hazelcast.internal.serialization.InternalSerializationService;
import com.hazelcast.spi.impl.NodeEngineImpl;

import java.lang.reflect.Method;
import java.util.Collections;

import static org.junit.jupiter.api.Assertions.assertEquals;

/**
 * The overview fast path reads jobName straight from the JobImmutableInformation buffer. It must
 * stay field-aligned with {@code JobImmutableInformation#writeData}: a misaligned read turns the
 * readString length prefix into mid-payload bytes, and for large jobs (multi-pipeline, multi-table
 * payloads of several MB) megabytes of raw serialized content come back as the job name.
 */
public class JobInfoServiceDecodeJobBasicInfoTest
        extends AbstractSeaTunnelServerTest<JobInfoServiceDecodeJobBasicInfoTest> {

    @Test
    void fastPathDecodesJobNameFromLargePayload() throws Exception {
        InternalSerializationService serializationService =
                (InternalSerializationService) nodeEngine.getSerializationService();
        // jobId low 32 bits = 0x00100000: with the historical misaligned fast path the
        // readString length prefix landed exactly on these bytes — a positive in-bounds
        // length (1 MB) that made the decode return megabytes of raw serialized content.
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

        // Pad the payload to multi-MB scale like a few-hundred-pipeline job: with the historical
        // misaligned fast path, readString consumed mid-payload bytes as its length prefix and
        // returned megabytes of raw serialized content instead of the job name.
        org.apache.seatunnel.engine.core.job.JobInfo jobInfo =
                new org.apache.seatunnel.engine.core.job.JobInfo();
        java.lang.reflect.Field dataField =
                org.apache.seatunnel.engine.core.job.JobInfo.class.getDeclaredField(
                        "jobImmutableInformation");
        dataField.setAccessible(true);
        dataField.set(jobInfo, serializationService.toData(information));
        java.lang.reflect.Field vertexDataField =
                JobImmutableInformation.class.getDeclaredField("logicalVertexDataList");
        vertexDataField.setAccessible(true);
        java.util.List<Object> vertexDataList =
                (java.util.List<Object>) vertexDataField.get(information);
        vertexDataList.add(serializationService.toData(new byte[8 * 1024 * 1024]));

        JobInfoService service = new JobInfoService((NodeEngineImpl) nodeEngine);
        Method method =
                JobInfoService.class.getDeclaredMethod(
                        "decodeJobBasicInfo", org.apache.seatunnel.engine.core.job.JobInfo.class);
        method.setAccessible(true);
        Object basicInfo = method.invoke(service, jobInfo);

        Assertions.assertNotNull(basicInfo);
        java.lang.reflect.Field nameField = basicInfo.getClass().getDeclaredField("jobName");
        nameField.setAccessible(true);
        assertEquals(jobName, nameField.get(basicInfo));
    }
}
