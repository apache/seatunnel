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

package org.apache.seatunnel.api.signal;

import org.apache.seatunnel.api.configuration.Option;
import org.apache.seatunnel.api.configuration.ReadonlyConfig;
import org.apache.seatunnel.api.configuration.util.Condition;
import org.apache.seatunnel.api.configuration.util.ConditionExtension;
import org.apache.seatunnel.api.configuration.util.Conditions;
import org.apache.seatunnel.api.configuration.util.OptionValidationException;

import java.time.LocalTime;
import java.time.ZoneId;
import java.time.format.DateTimeFormatter;
import java.time.format.DateTimeParseException;
import java.time.format.ResolverStyle;
import java.util.Locale;
import java.util.Map;
import java.util.Set;

import static org.apache.seatunnel.api.options.EnvCommonOptions.SINK_FLUSH_WINDOW;

/**
 * Requires distinct local times in strict HH:mm format and a known IANA time zone. An overnight
 * window is valid. A configured window must be valid even if the timer is disabled.
 */
public final class FlushWindowValidator implements ConditionExtension<Map<String, Object>> {
    private static final DateTimeFormatter TIME_FORMAT =
            DateTimeFormatter.ofPattern("HH:mm", Locale.ROOT)
                    .withResolverStyle(ResolverStyle.STRICT);
    private static final Set<String> ZONE_IDS = ZoneId.getAvailableZoneIds();

    /** Flat JSON keys do not necessarily have a parent map in the static validation view. */
    public static Condition<String> field(Option<String> option) {
        return Conditions.extension(
                option,
                new ConditionExtension<String>() {
                    @Override
                    public String description() {
                        return "requires a complete daily window";
                    }

                    @Override
                    public boolean evaluate(ReadonlyConfig config, String value) {
                        if (!config.getOptional(SINK_FLUSH_WINDOW).isPresent()) {
                            TimerFlushOptions.validateTimerOptions(config.getSourceMap());
                        }
                        return true;
                    }
                });
    }

    @Override
    public String description() {
        return "start and end must be distinct HH:mm times, and timezone must be a valid IANA zone ID";
    }

    @Override
    public boolean evaluate(ReadonlyConfig config, Map<String, Object> window) {
        LocalTime start = parseTime(window.get("start"), "start");
        LocalTime end = parseTime(window.get("end"), "end");
        if (start.equals(end)) {
            throw new OptionValidationException(
                    SINK_FLUSH_WINDOW.key() + " start and end must be different");
        }
        Object timezone = window.get("timezone");
        if (!(timezone instanceof String) || !ZONE_IDS.contains(timezone)) {
            throw new OptionValidationException(
                    SINK_FLUSH_WINDOW.key() + ".timezone must be a valid IANA zone ID");
        }
        return true;
    }

    private static LocalTime parseTime(Object value, String field) {
        if (value instanceof String) {
            try {
                return LocalTime.parse((String) value, TIME_FORMAT);
            } catch (DateTimeParseException ignored) {
                // Report the field and expected format without echoing user input.
            }
        }
        throw new OptionValidationException(
                SINK_FLUSH_WINDOW.key() + "." + field + " must be a time in HH:mm format");
    }
}
