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

import org.apache.seatunnel.shade.com.fasterxml.jackson.core.JsonProcessingException;
import org.apache.seatunnel.shade.com.fasterxml.jackson.databind.JsonNode;

import org.apache.seatunnel.common.utils.JsonUtils;

import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.time.format.DateTimeFormatter;
import java.util.Locale;
import java.util.StringJoiner;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

final class JobDetailFormatter {
    private static final DateTimeFormatter TIMESTAMP =
            DateTimeFormatter.ofPattern("uuuu-MM-dd HH:mm:ss XXX", Locale.ROOT);
    // The server serializes map keys using PipelineLocation and TaskGroupLocation.toString().
    private static final Pattern PIPELINE_ID = Pattern.compile("\\bpipelineId=(-?\\d+)");
    private static final Pattern TASK_GROUP_ID = Pattern.compile("\\btaskGroupId=(-?\\d+)");

    private JobDetailFormatter() {}

    static String format(long jobId, String response, Clock clock) {
        JsonNode job;
        try {
            job = JsonUtils.stringToJsonNode(response);
        } catch (JsonProcessingException e) {
            return response;
        }
        if (job != null && job.hasNonNull("err")) {
            String message = job.get("err").asText();
            // The server reports a missing job as "jobId : <id> not found". Match the shape
            // instead of the exact wording so a server-side rewording cannot silently drop
            // the friendly rendering; any other error keeps the full message.
            return message.startsWith("jobId : ") && message.endsWith(" not found")
                    ? "Job " + jobId + " was not found in this cluster."
                    : "Job query failed: " + message;
        }
        if (job == null || !job.hasNonNull("jobStatus")) {
            return response;
        }

        StringJoiner lines = new StringJoiner(System.lineSeparator());
        lines.add("Job ID: " + jobId);
        lines.add("Job Name: " + job.path("jobName").asText("-"));
        String status = job.get("jobStatus").asText();
        lines.add("Job Status: " + status);
        addTime(lines, "Submit Time", job.path("submitTime"), clock);
        JsonNode start = job.path("startTime");
        JsonNode finish = job.path("finishTime");
        addTime(lines, "Start Time", start, clock);
        addTime(lines, "Finish Time", finish, clock);
        if (start.isIntegralNumber() && (finish.isIntegralNumber() || "RUNNING".equals(status))) {
            long end = finish.asLong(clock.millis());
            if (end >= start.longValue()) {
                Duration elapsed = Duration.ofMillis(end - start.longValue());
                lines.add(
                        String.format(
                                Locale.ROOT,
                                "Duration: %d:%02d:%02d",
                                elapsed.toHours(),
                                elapsed.toMinutesPart(),
                                elapsed.toSecondsPart()));
            }
        }
        if (job.hasNonNull("errorMessage") && !job.get("errorMessage").asText().isEmpty()) {
            lines.add("Error: " + job.get("errorMessage").asText());
        }
        job.path("pipelineStateMapperMap")
                .fields()
                .forEachRemaining(
                        pipeline -> {
                            JsonNode state = pipeline.getValue();
                            lines.add(
                                    "Pipeline "
                                            + locationId(pipeline.getKey(), PIPELINE_ID)
                                            + ": "
                                            + state.path("pipelineStatus").asText("-"));
                            state.path("executionStateMap")
                                    .fields()
                                    .forEachRemaining(
                                            task ->
                                                    lines.add(
                                                            "  Task group "
                                                                    + locationId(
                                                                            task.getKey(),
                                                                            TASK_GROUP_ID)
                                                                    + ": "
                                                                    + task.getValue().asText("-")));
                        });
        return lines.toString();
    }

    private static void addTime(StringJoiner lines, String label, JsonNode time, Clock clock) {
        if (time.isIntegralNumber()) {
            lines.add(
                    label
                            + ": "
                            + TIMESTAMP.format(
                                    Instant.ofEpochMilli(time.longValue())
                                            .atZone(clock.getZone())));
        }
    }

    private static String locationId(String location, Pattern id) {
        Matcher matcher = id.matcher(location);
        return matcher.find() ? matcher.group(1) : location;
    }
}
