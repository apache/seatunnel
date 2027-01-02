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

package org.apache.seatunnel.engine.client;

import org.apache.seatunnel.engine.client.job.JobClient;
import org.apache.seatunnel.engine.client.job.JobMetricsRunner;

import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

public class JobClientTest {

    private JobClient jobClient;
    private SeaTunnelHazelcastClient hazelcastClient;

    @BeforeEach
    public void setUp() {
        hazelcastClient = mock(SeaTunnelHazelcastClient.class);
        jobClient = new JobClient(hazelcastClient);
    }

    @Test
    public void testNormalCaseWithCommittedMetrics() {
        String metricsJson =
                "{"
                        + "\"SourceReceivedCount\": [{\"value\": 1000, \"name\": \"source1\"}],"
                        + "\"SinkWriteCount\": [{\"value\": 950, \"name\": \"sink1\"}],"
                        + "\"SinkCommittedCount\": [{\"value\": 900, \"name\": \"sink1\"}]"
                        + "}";

        when(hazelcastClient.requestOnMasterAndDecodeResponse(any(), any()))
                .thenReturn(metricsJson);

        JobMetricsRunner.JobMetricsSummary summary = jobClient.getJobMetricsSummary(123456L);

        Assertions.assertNotNull(summary);
        Assertions.assertEquals(1000L, summary.getSourceReadCount());
        Assertions.assertEquals(950L, summary.getSinkWriteCount());
        Assertions.assertEquals(900L, summary.getSinkCommittedCount());
    }

    @Test
    public void testWithoutCommittedMetrics() {
        String metricsJson =
                "{"
                        + "\"SourceReceivedCount\": [{\"value\": 1000, \"name\": \"source1\"}],"
                        + "\"SinkWriteCount\": [{\"value\": 950, \"name\": \"sink1\"}]"
                        + "}";

        when(hazelcastClient.requestOnMasterAndDecodeResponse(any(), any()))
                .thenReturn(metricsJson);

        JobMetricsRunner.JobMetricsSummary summary = jobClient.getJobMetricsSummary(123456L);

        Assertions.assertNotNull(summary);
        Assertions.assertEquals(1000L, summary.getSourceReadCount());
        Assertions.assertEquals(950L, summary.getSinkWriteCount());
        Assertions.assertEquals(0L, summary.getSinkCommittedCount());
    }

    @Test
    public void testEmptyMetrics() {
        String metricsJson = "{}";

        when(hazelcastClient.requestOnMasterAndDecodeResponse(any(), any()))
                .thenReturn(metricsJson);

        JobMetricsRunner.JobMetricsSummary summary = jobClient.getJobMetricsSummary(123456L);

        Assertions.assertNotNull(summary);
        Assertions.assertEquals(0L, summary.getSourceReadCount());
        Assertions.assertEquals(0L, summary.getSinkWriteCount());
        Assertions.assertEquals(0L, summary.getSinkCommittedCount());
    }

    @Test
    public void testEmptyArrays() {
        String metricsJson =
                "{"
                        + "\"SourceReceivedCount\": [],"
                        + "\"SinkWriteCount\": [],"
                        + "\"SinkCommittedCount\": []"
                        + "}";

        when(hazelcastClient.requestOnMasterAndDecodeResponse(any(), any()))
                .thenReturn(metricsJson);

        JobMetricsRunner.JobMetricsSummary summary = jobClient.getJobMetricsSummary(123456L);

        Assertions.assertNotNull(summary);
        Assertions.assertEquals(0L, summary.getSourceReadCount());
        Assertions.assertEquals(0L, summary.getSinkWriteCount());
        Assertions.assertEquals(0L, summary.getSinkCommittedCount());
    }

    @Test
    public void testMultipleSinks() {
        String metricsJson =
                "{"
                        + "\"SourceReceivedCount\": ["
                        + "  {\"value\": 500, \"name\": \"source1\"},"
                        + "  {\"value\": 600, \"name\": \"source2\"}"
                        + "],"
                        + "\"SinkWriteCount\": ["
                        + "  {\"value\": 100, \"name\": \"sink1\"},"
                        + "  {\"value\": 400, \"name\": \"sink2\"},"
                        + "  {\"value\": 300, \"name\": \"sink3\"},"
                        + "  {\"value\": 300, \"name\": \"sink4\"}"
                        + "],"
                        + "\"SinkCommittedCount\": ["
                        + "  {\"value\": 100, \"name\": \"sink1\"},"
                        + "  {\"value\": 380, \"name\": \"sink2\"},"
                        + "  {\"value\": 290, \"name\": \"sink3\"},"
                        + "  {\"value\": 290, \"name\": \"sink4\"}"
                        + "]"
                        + "}";

        when(hazelcastClient.requestOnMasterAndDecodeResponse(any(), any()))
                .thenReturn(metricsJson);

        JobMetricsRunner.JobMetricsSummary summary = jobClient.getJobMetricsSummary(123456L);

        Assertions.assertNotNull(summary);
        Assertions.assertEquals(1100L, summary.getSourceReadCount());
        Assertions.assertEquals(1100L, summary.getSinkWriteCount());
        Assertions.assertEquals(1060L, summary.getSinkCommittedCount());
    }

    @Test
    public void testCommittedLessThanWrite() {
        String metricsJson =
                "{"
                        + "\"SourceReceivedCount\": [{\"value\": 1000, \"name\": \"source1\"}],"
                        + "\"SinkWriteCount\": [{\"value\": 1000, \"name\": \"sink1\"}],"
                        + "\"SinkCommittedCount\": [{\"value\": 800, \"name\": \"sink1\"}]"
                        + "}";

        when(hazelcastClient.requestOnMasterAndDecodeResponse(any(), any()))
                .thenReturn(metricsJson);

        JobMetricsRunner.JobMetricsSummary summary = jobClient.getJobMetricsSummary(123456L);

        Assertions.assertNotNull(summary);
        Assertions.assertEquals(1000L, summary.getSourceReadCount());
        Assertions.assertEquals(1000L, summary.getSinkWriteCount());
        Assertions.assertEquals(800L, summary.getSinkCommittedCount());
    }

    @Test
    public void testCommittedEqualsWrite() {
        String metricsJson =
                "{"
                        + "\"SourceReceivedCount\": [{\"value\": 1000, \"name\": \"source1\"}],"
                        + "\"SinkWriteCount\": [{\"value\": 1000, \"name\": \"sink1\"}],"
                        + "\"SinkCommittedCount\": [{\"value\": 1000, \"name\": \"sink1\"}]"
                        + "}";

        when(hazelcastClient.requestOnMasterAndDecodeResponse(any(), any()))
                .thenReturn(metricsJson);

        JobMetricsRunner.JobMetricsSummary summary = jobClient.getJobMetricsSummary(123456L);

        Assertions.assertNotNull(summary);
        Assertions.assertEquals(1000L, summary.getSourceReadCount());
        Assertions.assertEquals(1000L, summary.getSinkWriteCount());
        Assertions.assertEquals(1000L, summary.getSinkCommittedCount());
    }

    @Test
    public void testInvalidJson() {
        String metricsJson = "invalid json {{}";

        when(hazelcastClient.requestOnMasterAndDecodeResponse(any(), any()))
                .thenReturn(metricsJson);

        JobMetricsRunner.JobMetricsSummary summary = jobClient.getJobMetricsSummary(123456L);

        Assertions.assertNotNull(summary);
        Assertions.assertEquals(0L, summary.getSourceReadCount());
        Assertions.assertEquals(0L, summary.getSinkWriteCount());
        Assertions.assertEquals(0L, summary.getSinkCommittedCount());
    }

    @Test
    public void testNullMetrics() {
        when(hazelcastClient.requestOnMasterAndDecodeResponse(any(), any())).thenReturn("null");

        JobMetricsRunner.JobMetricsSummary summary = jobClient.getJobMetricsSummary(123456L);

        Assertions.assertNotNull(summary);
        Assertions.assertEquals(0L, summary.getSourceReadCount());
        Assertions.assertEquals(0L, summary.getSinkWriteCount());
        Assertions.assertEquals(0L, summary.getSinkCommittedCount());
    }

    @Test
    public void testZeroValues() {
        String metricsJson =
                "{"
                        + "\"SourceReceivedCount\": [{\"value\": 0, \"name\": \"source1\"}],"
                        + "\"SinkWriteCount\": [{\"value\": 0, \"name\": \"sink1\"}],"
                        + "\"SinkCommittedCount\": [{\"value\": 0, \"name\": \"sink1\"}]"
                        + "}";

        when(hazelcastClient.requestOnMasterAndDecodeResponse(any(), any()))
                .thenReturn(metricsJson);

        JobMetricsRunner.JobMetricsSummary summary = jobClient.getJobMetricsSummary(123456L);

        Assertions.assertNotNull(summary);
        Assertions.assertEquals(0L, summary.getSourceReadCount());
        Assertions.assertEquals(0L, summary.getSinkWriteCount());
        Assertions.assertEquals(0L, summary.getSinkCommittedCount());
    }

    @Test
    public void testRowsFilteredByTransformAreNotSinkErrors() {
        // A SQL WHERE keeps 4 of 7 rows: reads and writes differ, but no row failed.
        String metricsJson =
                "{"
                        + "\"SourceReceivedCount\": [{\"value\": 7}],"
                        + "\"SinkWriteCount\": [{\"value\": 4}],"
                        + "\"SinkCommittedCount\": [{\"value\": 4}],"
                        + "\"SinkErrorRecordsRouted#2\": [{\"value\": 0}],"
                        + "\"SinkErrorRecordsDropped#2\": [{\"value\": 0}]"
                        + "}";

        when(hazelcastClient.requestOnMasterAndDecodeResponse(any(), any()))
                .thenReturn(metricsJson);

        JobMetricsRunner.JobMetricsSummary summary = jobClient.getJobMetricsSummary(123456L);

        Assertions.assertEquals(7L, summary.getSourceReadCount());
        Assertions.assertEquals(4L, summary.getSinkWriteCount());
        Assertions.assertEquals(0L, summary.getSinkErrorRecordsRouted());
        Assertions.assertEquals(0L, summary.getSinkErrorRecordsDropped());
        Assertions.assertEquals(0L, summary.getSinkErrorRecordsCount());
    }

    @Test
    public void testSinkErrorRecordsSummedOverSinksAndTasks() {
        // Two sinks (ids 2 and 3), each counter reported once per parallel task.
        String metricsJson =
                "{"
                        + "\"SourceReceivedCount\": [{\"value\": 10}],"
                        + "\"SinkWriteCount\": [{\"value\": 8}, {\"value\": 7}],"
                        + "\"SinkErrorRecordsRouted#2\": [{\"value\": 1}, {\"value\": 1}],"
                        + "\"SinkErrorRecordsRouted#3\": [{\"value\": 0}, {\"value\": 3}],"
                        + "\"SinkErrorRecordsDropped#2\": [{\"value\": 0}, {\"value\": 0}],"
                        + "\"SinkErrorRecordsDropped#3\": [{\"value\": 2}],"
                        + "\"SinkWriteCount#fake.table\": [{\"value\": 15}]"
                        + "}";

        when(hazelcastClient.requestOnMasterAndDecodeResponse(any(), any()))
                .thenReturn(metricsJson);

        JobMetricsRunner.JobMetricsSummary summary = jobClient.getJobMetricsSummary(123456L);

        Assertions.assertEquals(10L, summary.getSourceReadCount());
        Assertions.assertEquals(15L, summary.getSinkWriteCount());
        Assertions.assertEquals(5L, summary.getSinkErrorRecordsRouted());
        Assertions.assertEquals(2L, summary.getSinkErrorRecordsDropped());
        Assertions.assertEquals(7L, summary.getSinkErrorRecordsCount());
    }
}
