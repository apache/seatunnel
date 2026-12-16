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

package org.apache.seatunnel.core.starter.seatunnel.command;

import org.junit.jupiter.api.Test;

import java.time.Clock;
import java.time.Instant;
import java.time.ZoneOffset;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

class JobDetailFormatterTest {
    private static final Clock CLOCK = Clock.fixed(Instant.ofEpochMilli(135000), ZoneOffset.UTC);

    @Test
    void formatsFinishedJobWithPipelineAndTaskDetails() {
        String job =
                "{\"jobName\":\"orders\",\"jobStatus\":\"FINISHED\",\"submitTime\":0,"
                        + "\"startTime\":1000,\"finishTime\":61000,\"pipelineStateMapperMap\":{"
                        + "\"PipelineLocation(jobId=42, pipelineId=1)\":{\"pipelineStatus\":\"FINISHED\","
                        + "\"executionStateMap\":{\"TaskGroupLocation{jobId=42, pipelineId=1, taskGroupId=2}\":\"FINISHED\"}}}}";
        assertEquals(
                String.join(
                        System.lineSeparator(),
                        "Job ID: 42",
                        "Job Name: orders",
                        "Job Status: FINISHED",
                        "Submit Time: 1970-01-01 00:00:00 Z",
                        "Start Time: 1970-01-01 00:00:01 Z",
                        "Finish Time: 1970-01-01 00:01:01 Z",
                        "Duration: 0:01:00",
                        "Pipeline 1: FINISHED",
                        "  Task group 2: FINISHED"),
                JobDetailFormatter.format(42, job, CLOCK));
    }

    @Test
    void showsElapsedTimeOnlyAfterTheJobStarts() {
        String running =
                JobDetailFormatter.format(
                        42,
                        "{\"jobStatus\":\"RUNNING\",\"startTime\":0,\"finishTime\":null}",
                        CLOCK);
        assertTrue(running.contains("Duration: 0:02:15"));
        assertFalse(running.contains("Finish Time"));
        String pending =
                JobDetailFormatter.format(
                        42, "{\"jobStatus\":\"PENDING\",\"startTime\":null}", CLOCK);
        assertFalse(pending.contains("Duration"));
        assertFalse(pending.contains("Start Time"));
    }

    @Test
    void distinguishesJobFailureFromQueryErrors() {
        String failed =
                JobDetailFormatter.format(
                        42,
                        "{\"jobStatus\":\"FAILED\",\"errorMessage\":\"Sink unavailable\"}",
                        CLOCK);
        assertTrue(failed.contains("Job Status: FAILED"));
        assertTrue(failed.contains("Error: Sink unavailable"));
        assertEquals(
                "Job 42 was not found in this cluster.",
                JobDetailFormatter.format(42, "{\"err\":\"jobId : 42 not found\"}", CLOCK));
        // The friendly rendering matches the job-not-found shape, not the exact server
        // wording, so a reworded variant with extra detail still renders friendly.
        assertEquals(
                "Job 42 was not found in this cluster.",
                JobDetailFormatter.format(
                        42, "{\"err\":\"jobId : 42 (history) not found\"}", CLOCK));
        assertEquals(
                "Job query failed: serialization failed",
                JobDetailFormatter.format(42, "{\"err\":\"serialization failed\"}", CLOCK));
    }

    @Test
    void preservesUnrecognizedResponses() {
        assertEquals(
                "unexpected response", JobDetailFormatter.format(42, "unexpected response", CLOCK));
        assertEquals("{}", JobDetailFormatter.format(42, "{}", CLOCK));
    }
}
