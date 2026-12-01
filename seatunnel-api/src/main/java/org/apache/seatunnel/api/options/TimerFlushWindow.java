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

import java.time.Instant;
import java.time.LocalTime;
import java.time.ZoneId;
import java.util.Map;

/** Recurring job-local time window for the Zeta source's flush timer. */
public final class TimerFlushWindow {
    private final LocalTime start;
    private final LocalTime end;
    private final ZoneId zone;

    private TimerFlushWindow(LocalTime start, LocalTime end, ZoneId zone) {
        this.start = start;
        this.end = end;
        this.zone = zone;
    }

    /**
     * Constructs a runtime window from validated timer options, or null for an unrestricted timer.
     */
    public static TimerFlushWindow fromEnv(Map<String, Object> env) {
        Map<String, Object> options = EnvOptionRule.validateTimerOptions(env);
        Object start = options.get(EnvCommonOptions.SINK_FLUSH_WINDOW_START.key());
        if (start == null) {
            return null;
        }
        return new TimerFlushWindow(
                LocalTime.parse((String) start),
                LocalTime.parse((String) options.get(EnvCommonOptions.SINK_FLUSH_WINDOW_END.key())),
                ZoneId.of((String) options.get(EnvCommonOptions.SINK_FLUSH_WINDOW_TIMEZONE.key())));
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
}
