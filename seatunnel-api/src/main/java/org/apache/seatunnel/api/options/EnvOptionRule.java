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

import org.apache.seatunnel.api.configuration.ReadonlyConfig;
import org.apache.seatunnel.api.configuration.util.ConditionExtension;
import org.apache.seatunnel.api.configuration.util.Conditions;
import org.apache.seatunnel.api.configuration.util.ConfigValidator;
import org.apache.seatunnel.api.configuration.util.OptionRule;
import org.apache.seatunnel.api.configuration.util.OptionValidationException;
import org.apache.seatunnel.api.table.factory.Factory;

import com.google.auto.service.AutoService;

import java.time.LocalTime;
import java.time.ZoneId;
import java.time.format.DateTimeFormatter;
import java.time.format.DateTimeParseException;
import java.time.format.ResolverStyle;
import java.util.HashMap;
import java.util.Locale;
import java.util.Map;
import java.util.Set;

@AutoService(Factory.class)
public class EnvOptionRule implements Factory {

    @Override
    public String factoryIdentifier() {
        return "EnvOptionRule";
    }

    @Override
    public OptionRule optionRule() {
        return timerOptions(
                        OptionRule.builder()
                                .required(EnvCommonOptions.JOB_MODE)
                                .optional(
                                        EnvCommonOptions.JOB_NAME,
                                        EnvCommonOptions.PARALLELISM,
                                        EnvCommonOptions.JOB_RETRY_TIMES,
                                        EnvCommonOptions.JOB_RETRY_INTERVAL_SECONDS,
                                        EnvCommonOptions.JARS,
                                        EnvCommonOptions.CHECKPOINT_INTERVAL,
                                        EnvCommonOptions.CHECKPOINT_TIMEOUT,
                                        EnvCommonOptions.CHECKPOINT_MIN_PAUSE,
                                        EnvCommonOptions.CHECKPOINT_RETAIN_AFTER_JOB_CANCELLED,
                                        EnvCommonOptions.READ_LIMIT_ROW_PER_SECOND,
                                        EnvCommonOptions.READ_LIMIT_BYTES_PER_SECOND,
                                        EnvCommonOptions.SAVEMODE_EXECUTE_LOCATION,
                                        MultiTableCommonOptions.MULTI_TABLE_FAILURE_POLICY,
                                        EnvCommonOptions.CUSTOM_PARAMETERS,
                                        EnvCommonOptions.NODE_TAG_FILTER))
                .build();
    }

    private static final Object UNSET = new Object();
    private static final DateTimeFormatter TIME_FORMAT =
            DateTimeFormatter.ofPattern("HH:mm", Locale.ROOT)
                    .withResolverStyle(ResolverStyle.STRICT);
    private static final Set<String> ZONE_IDS = ZoneId.getAvailableZoneIds();

    private static OptionRule.Builder timerOptions(OptionRule.Builder builder) {
        return builder.optional(
                        EnvCommonOptions.SINK_FLUSH_INTERVAL,
                        Conditions.extension(
                                EnvCommonOptions.SINK_FLUSH_INTERVAL,
                                new ConditionExtension<Long>() {
                                    @Override
                                    public String description() {
                                        return "a configured window requires distinct HH:mm bounds and an explicit IANA timezone";
                                    }

                                    @Override
                                    public boolean evaluate(ReadonlyConfig config, Long interval) {
                                        validateWindow(config.getSourceMap());
                                        return true;
                                    }
                                }))
                .optional(
                        EnvCommonOptions.SINK_FLUSH_WINDOW,
                        EnvCommonOptions.SINK_FLUSH_WINDOW_START,
                        EnvCommonOptions.SINK_FLUSH_WINDOW_END,
                        EnvCommonOptions.SINK_FLUSH_WINDOW_TIMEZONE);
    }

    /**
     * Normalizes only timer options after the existing SDK/file map merge. Exact dotted keys win
     * over nested spellings, including partially dotted objects produced by ConfigBuilder. The
     * explicit interval default also runs the window rule when the timer is disabled.
     */
    public static Map<String, Object> normalizeTimerOptions(Map<String, Object> env) {
        Map<String, Object> normalized = env == null ? new HashMap<>() : new HashMap<>(env);
        for (String key :
                new String[] {
                    EnvCommonOptions.SINK_FLUSH_INTERVAL.key(),
                    EnvCommonOptions.SINK_FLUSH_WINDOW.key(),
                    EnvCommonOptions.SINK_FLUSH_WINDOW_START.key(),
                    EnvCommonOptions.SINK_FLUSH_WINDOW_END.key(),
                    EnvCommonOptions.SINK_FLUSH_WINDOW_TIMEZONE.key()
                }) {
            Object value = valueAt(env, key);
            if (value != UNSET) {
                normalized.put(key, value);
            }
        }
        if (normalized.get(EnvCommonOptions.SINK_FLUSH_INTERVAL.key()) == null) {
            normalized.put(
                    EnvCommonOptions.SINK_FLUSH_INTERVAL.key(),
                    EnvCommonOptions.SINK_FLUSH_INTERVAL.defaultValue());
        }
        return normalized;
    }

    /** Validates the shared timer rule without imposing job.mode on serialized job submissions. */
    public static Map<String, Object> validateTimerOptions(Map<String, Object> env) {
        Map<String, Object> normalized = normalizeTimerOptions(env);
        ConfigValidator.of(ReadonlyConfig.fromMap(normalized))
                .validate(timerOptions(OptionRule.builder()).build());
        return normalized;
    }

    private static void validateWindow(Map<String, Object> env) {
        String key = EnvCommonOptions.SINK_FLUSH_WINDOW.key();
        Object window = valueAt(env, key);
        if (window != UNSET && !(window instanceof Map)) {
            throw new OptionValidationException(key + " must be an object");
        }
        Object startValue = valueAt(env, EnvCommonOptions.SINK_FLUSH_WINDOW_START.key());
        Object endValue = valueAt(env, EnvCommonOptions.SINK_FLUSH_WINDOW_END.key());
        Object zoneValue = valueAt(env, EnvCommonOptions.SINK_FLUSH_WINDOW_TIMEZONE.key());
        if (window == UNSET && startValue == UNSET && endValue == UNSET && zoneValue == UNSET) {
            return;
        }
        LocalTime start = parseTime(startValue, EnvCommonOptions.SINK_FLUSH_WINDOW_START.key());
        LocalTime end = parseTime(endValue, EnvCommonOptions.SINK_FLUSH_WINDOW_END.key());
        if (start.equals(end)) {
            throw new OptionValidationException(key + " start and end must be different");
        }
        if (!(zoneValue instanceof String) || !ZONE_IDS.contains(zoneValue)) {
            throw new OptionValidationException(
                    EnvCommonOptions.SINK_FLUSH_WINDOW_TIMEZONE.key()
                            + " must be a valid IANA zone ID");
        }
    }

    private static LocalTime parseTime(Object value, String key) {
        if (value instanceof String) {
            try {
                return LocalTime.parse((String) value, TIME_FORMAT);
            } catch (DateTimeParseException ignored) {
                // Report the key and expected format without echoing user input.
            }
        }
        throw new OptionValidationException(key + " must be a time in HH:mm format");
    }

    private static Object valueAt(Map<?, ?> values, String path) {
        if (values == null) {
            return UNSET;
        }
        if (values.containsKey(path)) {
            return values.get(path);
        }
        for (int dot = path.lastIndexOf('.'); dot > 0; dot = path.lastIndexOf('.', dot - 1)) {
            Object prefix = values.get(path.substring(0, dot));
            if (prefix instanceof Map) {
                Object value = valueAt((Map<?, ?>) prefix, path.substring(dot + 1));
                if (value != UNSET) {
                    return value;
                }
            }
        }
        return UNSET;
    }
}
