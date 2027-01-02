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

package org.apache.seatunnel.api.env;

import org.apache.seatunnel.api.configuration.util.OptionValidationException;
import org.apache.seatunnel.api.options.EnvCommonOptions;
import org.apache.seatunnel.api.options.JobEnvironmentConfig;
import org.apache.seatunnel.api.signal.TimerFlushOptions;

import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.Map;

class JobEnvironmentConfigTest {
    @Test
    void fileIntervalWinsAcrossAllSpellings() {
        for (Map<String, Object> sdk : intervals(500L)) {
            for (Map<String, Object> file : intervals(200L)) {
                Map<String, Object> merged = JobEnvironmentConfig.mergeAndValidate(sdk, file);
                Assertions.assertEquals(
                        200L,
                        TimerFlushOptions.fromJobEnv(merged)
                                .get(EnvCommonOptions.SINK_FLUSH_INTERVAL));
                Assertions.assertEquals(
                        500L,
                        TimerFlushOptions.fromJobEnv(sdk)
                                .get(EnvCommonOptions.SINK_FLUSH_INTERVAL));
            }
        }
    }

    private static Iterable<Map<String, Object>> intervals(long value) {
        return Arrays.asList(
                Map.of("job.mode", "BATCH", "sink.flush.interval", value),
                Map.of("job.mode", "BATCH", "sink.flush", Map.of("interval", value)),
                Map.of("job.mode", "BATCH", "sink", Map.of("flush", Map.of("interval", value))));
    }

    @Test
    void nestedFileWindowOverridesDottedSdkStartAndRetainsSdkEnd() {
        Map<String, Object> sdk =
                Map.of(
                        "sink.flush.window.start",
                        "05:00",
                        "sink.flush.window.end",
                        "06:00",
                        "sdk.only",
                        true);
        Map<String, Object> file =
                Map.of(
                        "job.mode",
                        "BATCH",
                        "sink",
                        Map.of(
                                "flush",
                                Map.of("window", Map.of("start", "23:00", "timezone", "UTC"))));
        Map<String, Object> merged = JobEnvironmentConfig.mergeAndValidate(sdk, file);
        Assertions.assertEquals(
                Map.of("start", "23:00", "end", "06:00", "timezone", "UTC"),
                TimerFlushOptions.fromJobEnv(merged).get(EnvCommonOptions.SINK_FLUSH_WINDOW));
        Assertions.assertEquals(true, merged.get("sdk.only"));
        Assertions.assertFalse(merged.containsKey("sink.flush.window.start"));
        JobEnvironmentConfig.validateSubmission(merged);
    }

    @Test
    void invalidEffectiveWindowIsRejectedBeforePlanning() {
        for (Map<String, Object> sdk : windowStart("06:00")) {
            for (Map<String, Object> file : windowStart("23:00")) {
                Map<String, Object> options = new HashMap<>();
                options.put("job.mode", "STREAMING");
                options.put("sink.flush.window.end", "06:00");
                options.put("sink.flush.window.timezone", "UTC");
                OptionValidationException error =
                        Assertions.assertThrows(
                                OptionValidationException.class,
                                () -> JobEnvironmentConfig.mergeAndValidate(sdk, options));
                Assertions.assertTrue(
                        error.getMessage().contains("start and end must be different"));

                options.putAll(file);
                Map<String, Object> merged = JobEnvironmentConfig.mergeAndValidate(sdk, options);
                JobEnvironmentConfig.validateSubmission(merged);
                Assertions.assertEquals(
                        Map.of("start", "23:00", "end", "06:00", "timezone", "UTC"),
                        TimerFlushOptions.fromJobEnv(merged)
                                .get(EnvCommonOptions.SINK_FLUSH_WINDOW));
            }
        }
    }

    private static Iterable<Map<String, Object>> windowStart(String value) {
        return Arrays.asList(
                Map.of("sink.flush.window.start", value),
                Map.of("sink.flush.window", Map.of("start", value)),
                Map.of("sink.flush", Map.of("window", Map.of("start", value))),
                Map.of("sink", Map.of("flush", Map.of("window", Map.of("start", value)))));
    }

    @Test
    void missingWindowRemainsAbsentAndDoesNotChangeOtherOptions() {
        Map<String, Object> file = Map.of("job.mode", "BATCH", "parallelism", 2);
        Assertions.assertEquals(
                Map.of("job.mode", "BATCH", "parallelism", 2, "sdk.only", true),
                JobEnvironmentConfig.mergeAndValidate(Map.of("sdk.only", true), file));
    }

    @Test
    void malformedWindowsFailInFileAndSubmissionValidation() {
        for (Object invalid :
                Arrays.asList(Map.of("start", "23:00"), Collections.emptyMap(), null)) {
            Map<String, Object> file = new HashMap<>();
            file.put("job.mode", "BATCH");
            file.put("sink.flush.window", invalid);
            Assertions.assertThrows(
                    OptionValidationException.class,
                    () -> JobEnvironmentConfig.mergeAndValidate(Collections.emptyMap(), file));
            Assertions.assertThrows(
                    OptionValidationException.class,
                    () -> JobEnvironmentConfig.validateSubmission(file));
        }
    }
}
