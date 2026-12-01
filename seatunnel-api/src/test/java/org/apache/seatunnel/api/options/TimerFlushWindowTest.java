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

package org.apache.seatunnel.api.options;

import org.apache.seatunnel.api.configuration.util.OptionValidationException;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.ValueSource;

import java.time.Instant;
import java.util.Collections;
import java.util.HashMap;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/** Covers window boundaries, midnight, daylight saving transitions and invalid configuration. */
class TimerFlushWindowTest {

    private static final String KEY = "sink.flush.window";

    @Test
    void missingWindowLeavesTimerUnrestricted() {
        assertNull(TimerFlushWindow.fromEnv(Collections.singletonMap("sink.flush.interval", 200)));
        assertNull(
                TimerFlushWindow.fromEnv(
                        Collections.singletonMap(
                                "sink",
                                Collections.singletonMap(
                                        "flush", Collections.singletonMap("interval", 200)))));
    }

    @Test
    void validatesExplicitObjectAndRequiredFields() {
        assertThrows(
                OptionValidationException.class,
                () -> TimerFlushWindow.fromEnv(Collections.singletonMap(KEY, null)));
        assertThrows(
                OptionValidationException.class,
                () -> TimerFlushWindow.fromEnv(Collections.singletonMap(KEY, "23:00")));
        assertThrows(
                OptionValidationException.class,
                () ->
                        TimerFlushWindow.fromEnv(
                                Collections.singletonMap(KEY, Collections.emptyMap())));
        assertThrows(
                OptionValidationException.class,
                () -> TimerFlushWindow.fromEnv(Collections.singletonMap(KEY + ".start", "23:00")));
        assertThrows(
                OptionValidationException.class,
                () -> TimerFlushWindow.fromEnv(window("23:00", "23:00", "UTC")));
        assertThrows(
                OptionValidationException.class,
                () -> TimerFlushWindow.fromEnv(window("23:00", "06:00", null)));
        assertThrows(
                OptionValidationException.class,
                () -> TimerFlushWindow.fromEnv(window("23:00", "06:00", "+05:30")));
        assertThrows(
                OptionValidationException.class,
                () -> TimerFlushWindow.fromEnv(window("23:00", "06:00", "Mars/Olympus")));
    }

    @ParameterizedTest
    @ValueSource(strings = {"", " ", "7:00", "24:00", "01:60", "07:00:01", "2026-02-10T07:00"})
    void rejectsValuesOtherThanStrictHoursAndMinutes(String invalidTime) {
        OptionValidationException error =
                assertThrows(
                        OptionValidationException.class,
                        () -> TimerFlushWindow.fromEnv(window(invalidTime, "08:00", "UTC")));
        assertTrue(error.getMessage().contains(KEY + ".start"));
    }

    @ParameterizedTest
    @CsvSource({"00:00,12:00,0,720", "23:00,06:00,1380,360", "12:34,12:35,754,755"})
    void agreesWithElapsedMinuteModelForWholeDay(
            String start, String end, int startMinute, int endMinute) {
        TimerFlushWindow parsed = TimerFlushWindow.fromEnv(window(start, end, "UTC"));
        Instant midnight = Instant.parse("2026-01-01T00:00:00Z");
        int durationMinutes = Math.floorMod(endMinute - startMinute, 1440);
        for (int minute = 0; minute < 1440; minute++) {
            boolean expected = Math.floorMod(minute - startMinute, 1440) < durationMinutes;
            assertEquals(expected, parsed.includes(midnight.plusSeconds(minute * 60L)));
        }
    }

    @Test
    void evaluatesActualInstantsAcrossSpringForwardAndFallBack() {
        TimerFlushWindow spring =
                TimerFlushWindow.fromEnv(window("02:15", "03:15", "America/New_York"));
        assertFalse(spring.includes(Instant.parse("2026-03-08T06:59:59Z")));
        assertTrue(spring.includes(Instant.parse("2026-03-08T07:00:00Z")));
        assertFalse(spring.includes(Instant.parse("2026-03-08T07:15:00Z")));

        TimerFlushWindow autumn =
                TimerFlushWindow.fromEnv(window("01:15", "01:45", "America/New_York"));
        assertTrue(autumn.includes(Instant.parse("2026-11-01T05:15:00Z")));
        assertTrue(autumn.includes(Instant.parse("2026-11-01T06:15:00Z")));
        assertFalse(autumn.includes(Instant.parse("2026-11-01T05:45:00Z")));
        assertFalse(autumn.includes(Instant.parse("2026-11-01T06:45:00Z")));
    }

    private static Map<String, Object> window(String start, String end, String zone) {
        Map<String, Object> result = new HashMap<>();
        result.put(KEY + ".start", start);
        result.put(KEY + ".end", end);
        result.put(KEY + ".timezone", zone);
        return result;
    }
}
