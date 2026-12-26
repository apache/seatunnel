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

import org.apache.seatunnel.api.configuration.ReadonlyConfig;
import org.apache.seatunnel.api.configuration.util.ConfigValidator;
import org.apache.seatunnel.api.configuration.util.OptionRule;
import org.apache.seatunnel.api.configuration.util.OptionValidationException;
import org.apache.seatunnel.api.options.EnvCommonOptions;
import org.apache.seatunnel.api.options.EnvOptionRule;
import org.apache.seatunnel.api.signal.TimerFlushOptions;

import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.Map;

public class EnvOptionRuleTest {
    @Test
    void flatWindowRequiresBothBoundsEvenWithoutParentMap() {
        ReadonlyConfig env =
                ReadonlyConfig.fromMap(
                        Map.of(
                                "job.mode",
                                "STREAMING",
                                "sink.flush.window.start",
                                "23:00",
                                "sink.flush.window.timezone",
                                "UTC"));
        OptionValidationException error =
                Assertions.assertThrows(
                        OptionValidationException.class,
                        () -> ConfigValidator.of(env).validate(new EnvOptionRule().optionRule()));
        Assertions.assertTrue(error.getMessage().contains("sink.flush.window.end"));
    }

    @Test
    public void testGetEnvOptionRules() throws Exception {
        OptionRule envOptionRules = new EnvOptionRule().optionRule();
        Assertions.assertNotNull(envOptionRules);
    }

    @Test
    void timerSpellingsNormalizeIdempotentlyWithoutChangingOtherOptions() {
        Map<String, Object> window = new HashMap<>();
        window.put("start", "23:00");
        window.put("end", "06:00");
        window.put("timezone", "UTC");
        Map<String, Object> flush = new HashMap<>();
        flush.put("interval", 200L);
        flush.put("window", window);
        Map<String, Object> dottedObject = new HashMap<>();
        dottedObject.put("sink.flush.interval", 200L);
        dottedObject.put("sink.flush.window", window);
        Map<String, Object> dottedLeaves = new HashMap<>();
        dottedLeaves.put("sink.flush.interval", 200L);
        dottedLeaves.put("sink.flush.window.start", "23:00");
        dottedLeaves.put("sink.flush.window.end", "06:00");
        dottedLeaves.put("sink.flush.window.timezone", "UTC");
        for (Map<String, Object> spelling :
                Arrays.<Map<String, Object>>asList(
                        Collections.singletonMap("sink", Collections.singletonMap("flush", flush)),
                        Collections.singletonMap("sink.flush", flush),
                        dottedObject,
                        dottedLeaves)) {
            Map<String, Object> env = new HashMap<>(spelling);
            env.put("custom.nested", Collections.singletonMap("unchanged", 7));
            Map<String, Object> result = TimerFlushOptions.normalizeTimerOptions(env);
            Assertions.assertEquals(
                    200L, ReadonlyConfig.fromMap(result).get(EnvCommonOptions.SINK_FLUSH_INTERVAL));
            Assertions.assertEquals(window, result.get("sink.flush.window"));
            Assertions.assertEquals(
                    window,
                    TimerFlushOptions.validateTimerOptions(env)
                            .get(EnvCommonOptions.SINK_FLUSH_WINDOW));
            Assertions.assertSame(env.get("custom.nested"), result.get("custom.nested"));
            Assertions.assertEquals(result, TimerFlushOptions.normalizeTimerOptions(result));
            Assertions.assertEquals(spelling.size() + 1, env.size(), "input must not be mutated");
        }
    }

    @Test
    void fullEnvRuleRejectsInvalidWindowsEvenWithDisabledOrAbsentInterval() {
        for (Long interval : new Long[] {null, 0L, -1L, 200L}) {
            Map<String, Object> env = new HashMap<>();
            env.put("job.mode", "STREAMING");
            if (interval != null) {
                env.put("sink.flush.interval", interval);
            }
            env.put("sink.flush.window", Collections.emptyMap());
            OptionValidationException error =
                    Assertions.assertThrows(
                            OptionValidationException.class,
                            () ->
                                    ConfigValidator.of(ReadonlyConfig.fromMap(env))
                                            .validate(new EnvOptionRule().optionRule()));
            Assertions.assertTrue(
                    error.getMessage().contains("sink.flush.window.start"), error::getMessage);
            env.put("sink.flush.window", null);
            Assertions.assertThrows(
                    OptionValidationException.class,
                    () -> TimerFlushOptions.validateTimerOptions(env));
        }
        ReadonlyConfig defaults = TimerFlushOptions.validateTimerOptions(Collections.emptyMap());
        Assertions.assertTrue(defaults.getSourceMap().isEmpty());
        Assertions.assertEquals(0L, defaults.get(EnvCommonOptions.SINK_FLUSH_INTERVAL));
    }

    @Test
    void missingSuffixFallsBackButExplicitNullKeepsPrecedence() {
        Map<String, Object> window = new HashMap<>();
        window.put("start", "23:00");
        window.put("end", "06:00");
        window.put("timezone", "UTC");
        Map<String, Object> env = new HashMap<>();
        Map<String, Object> longerPrefix = new HashMap<>();
        longerPrefix.put("interval", 200L);
        env.put("sink.flush", longerPrefix);
        env.put(
                "sink",
                Collections.singletonMap("flush", Collections.singletonMap("window", window)));
        Assertions.assertEquals(
                window,
                TimerFlushOptions.validateTimerOptions(env)
                        .get(EnvCommonOptions.SINK_FLUSH_WINDOW));
        window.remove("end");
        Assertions.assertThrows(
                OptionValidationException.class, () -> TimerFlushOptions.validateTimerOptions(env));
        window.put("end", "06:00");
        longerPrefix.put("window", null);
        Assertions.assertThrows(
                OptionValidationException.class, () -> TimerFlushOptions.validateTimerOptions(env));
    }

    @Test
    void invalidIntervalDiagnosticDoesNotEchoInput() {
        OptionValidationException error =
                Assertions.assertThrows(
                        OptionValidationException.class,
                        () ->
                                TimerFlushOptions.validateTimerOptions(
                                        Map.of("sink.flush.interval", "private-input")));
        Assertions.assertTrue(error.getMessage().contains("sink.flush.interval"));
        Assertions.assertFalse(error.getMessage().contains("private-input"));
    }
}
