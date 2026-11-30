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

package org.apache.seatunnel.engine.common.config;

import org.apache.seatunnel.api.options.EnvCommonOptions;

import java.time.Instant;
import java.time.LocalTime;
import java.time.ZoneId;
import java.time.format.DateTimeFormatter;
import java.time.format.DateTimeParseException;
import java.time.format.ResolverStyle;
import java.util.Locale;
import java.util.Map;
import java.util.Set;

/** Recurring job-local time window for the Zeta source's flush timer. */
public final class TimerFlushWindow {

    private static final String KEY = EnvCommonOptions.SINK_FLUSH_WINDOW.key();
    private static final String START_KEY = EnvCommonOptions.SINK_FLUSH_WINDOW_START.key();
    private static final String END_KEY = EnvCommonOptions.SINK_FLUSH_WINDOW_END.key();
    private static final String ZONE_KEY = EnvCommonOptions.SINK_FLUSH_WINDOW_TIMEZONE.key();
    private static final Object UNSET = new Object();
    private static final DateTimeFormatter TIME_FORMAT =
            DateTimeFormatter.ofPattern("HH:mm", Locale.ROOT)
                    .withResolverStyle(ResolverStyle.STRICT);
    private static final Set<String> ZONE_IDS = ZoneId.getAvailableZoneIds();

    private final LocalTime start;
    private final LocalTime end;
    private final ZoneId zone;

    private TimerFlushWindow(LocalTime start, LocalTime end, ZoneId zone) {
        this.start = start;
        this.end = end;
        this.zone = zone;
    }

    /** Returns null when the job has no window, or rejects a malformed explicit setting. */
    public static TimerFlushWindow fromEnv(Map<String, Object> env) {
        if (env == null) {
            return null;
        }
        Object window = valueAt(env, KEY);
        if (window != UNSET && !(window instanceof Map)) {
            throw new IllegalArgumentException(KEY + " must be an object");
        }
        Object startValue = valueAt(env, START_KEY);
        Object endValue = valueAt(env, END_KEY);
        Object zoneValue = valueAt(env, ZONE_KEY);
        if (window == UNSET && startValue == UNSET && endValue == UNSET && zoneValue == UNSET) {
            return null;
        }
        LocalTime start = parseTime(startValue, START_KEY);
        LocalTime end = parseTime(endValue, END_KEY);
        if (start.equals(end)) {
            throw new IllegalArgumentException(KEY + " start and end must be different");
        }
        if (!(zoneValue instanceof String) || !ZONE_IDS.contains(zoneValue)) {
            throw new IllegalArgumentException(ZONE_KEY + " must be a valid IANA zone ID");
        }
        return new TimerFlushWindow(start, end, ZoneId.of((String) zoneValue));
    }

    /**
     * Tests the tick in the configured zone, including the start and excluding the end. A start
     * after the end spans midnight. Repeated local times use the same rule on each occurrence, and
     * skipped local times do not produce ticks.
     */
    public boolean includes(Instant tick) {
        LocalTime localTime = tick.atZone(zone).toLocalTime();
        if (start.isBefore(end)) {
            return !localTime.isBefore(start) && localTime.isBefore(end);
        }
        return !localTime.isBefore(start) || localTime.isBefore(end);
    }

    private static LocalTime parseTime(Object value, String key) {
        if (value instanceof String) {
            try {
                return LocalTime.parse((String) value, TIME_FORMAT);
            } catch (DateTimeParseException ignored) {
                // Report the configuration key and the required format below.
            }
        }
        throw new IllegalArgumentException(key + " must be a time in HH:mm format");
    }

    // Job env options can contain nested objects and dotted keys. Check presence separately so
    // an explicit null is validated instead of being mistaken for an omitted window.
    private static Object valueAt(Map<?, ?> values, String path) {
        if (values.containsKey(path)) {
            return values.get(path);
        }
        for (int dot = path.lastIndexOf('.'); dot > 0; dot = path.lastIndexOf('.', dot - 1)) {
            Object prefix = values.get(path.substring(0, dot));
            if (prefix instanceof Map) {
                return valueAt((Map<?, ?>) prefix, path.substring(dot + 1));
            }
        }
        return UNSET;
    }
}
