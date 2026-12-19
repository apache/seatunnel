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

import org.apache.seatunnel.api.configuration.ReadonlyConfig;
import org.apache.seatunnel.api.configuration.util.Conditions;
import org.apache.seatunnel.api.configuration.util.ConfigValidator;
import org.apache.seatunnel.api.configuration.util.OptionRule;
import org.apache.seatunnel.api.configuration.util.OptionValidationException;

import java.util.Collections;
import java.util.HashMap;
import java.util.Map;
import java.util.Objects;

import static org.apache.seatunnel.api.options.EnvCommonOptions.SINK_FLUSH_INTERVAL;
import static org.apache.seatunnel.api.options.EnvCommonOptions.SINK_FLUSH_WINDOW;

/** Resolves nested and dotted flush settings consistently at submission and runtime. */
public final class TimerFlushOptions {
    private TimerFlushOptions() {}

    // A null value is explicit and must not fall back to a different spelling.
    private static final Object UNSET = new Object();
    private static final String[] WINDOW_FIELDS = {"start", "end", "timezone"};

    /**
     * Merges explicit timer settings without introducing defaults. Explicit file settings override
     * equivalent SDK settings regardless of their spelling.
     *
     * @param sdkEnv environment settings supplied through the SDK
     * @param fileEnv environment settings from the job definition
     * @return the full merged SDK and file environment, with file values taking precedence and no
     *     defaults added for omitted timer settings
     */
    public static Map<String, Object> merge(
            Map<String, Object> sdkEnv, Map<String, Object> fileEnv) {
        Map<String, Object> sdkTimer = resolveTimerOptions(sdkEnv);
        Map<String, Object> fileTimer = resolveTimerOptions(fileEnv);
        Object sdkWindow = sdkTimer.get(SINK_FLUSH_WINDOW.key());
        Object fileWindow = fileTimer.get(SINK_FLUSH_WINDOW.key());
        sdkTimer.putAll(fileTimer);
        if (sdkWindow instanceof Map && fileWindow instanceof Map) {
            Map<Object, Object> window = new HashMap<>((Map<?, ?>) sdkWindow);
            window.putAll((Map<?, ?>) fileWindow);
            sdkTimer.put(SINK_FLUSH_WINDOW.key(), window);
        }

        Map<String, Object> merged = new HashMap<>(sdkEnv);
        merged.putAll(fileEnv);
        Map<String, Object> rawTimer = resolveTimerOptions(merged);
        for (Map.Entry<String, Object> option : sdkTimer.entrySet()) {
            String key = option.getKey();
            if (Objects.equals(option.getValue(), rawTimer.getOrDefault(key, UNSET))) {
                continue;
            }
            // Preserve the original shape when it already resolves correctly. Otherwise remove
            // the aliases that would change the result when the worker reads the merged map.
            removeOption(merged, key);
            if (key.equals(SINK_FLUSH_WINDOW.key())) {
                for (String field : WINDOW_FIELDS) {
                    removeOption(merged, key + "." + field);
                }
            }
            merged.put(key, option.getValue());
        }
        return merged;
    }

    /**
     * Creates a validation view with explicit timer keys and an assembled window map.
     *
     * @param env raw environment settings
     * @return a copy with timer options available at their canonical keys and no synthetic defaults
     * @throws OptionValidationException if an explicit window is not an object or the interval is
     *     invalid
     */
    public static Map<String, Object> normalizeTimerOptions(Map<String, Object> env) {
        Map<String, Object> normalized = new HashMap<>(env == null ? Collections.emptyMap() : env);
        normalized.putAll(resolveTimerOptions(env));
        timerConfig(normalized);
        return normalized;
    }

    /**
     * Validates timer settings independently of job.mode.
     *
     * @param env environment settings from job submission
     * @return validated timer settings, with the interval default applied only when read
     * @throws OptionValidationException if explicit timer settings are invalid
     */
    public static ReadonlyConfig validateTimerOptions(Map<String, Object> env) {
        ReadonlyConfig timerConfig = timerConfig(resolveTimerOptions(env));
        ConfigValidator.of(timerConfig)
                .validate(
                        OptionRule.builder()
                                .optional(SINK_FLUSH_INTERVAL)
                                .optional(
                                        SINK_FLUSH_WINDOW,
                                        Conditions.extension(
                                                SINK_FLUSH_WINDOW, new FlushWindowValidator()))
                                .build());
        return timerConfig;
    }

    /** Reads the timer settings already validated during job submission. */
    public static ReadonlyConfig fromJobEnv(Map<String, Object> env) {
        return ReadonlyConfig.fromMap(resolveTimerOptions(env));
    }

    private static ReadonlyConfig timerConfig(Map<String, Object> env) {
        // Optional conditions do not run for null values. Reject an explicit malformed window
        // here so it cannot be mistaken for an omitted window by the option rule.
        if (env.containsKey(SINK_FLUSH_WINDOW.key())
                && !(env.get(SINK_FLUSH_WINDOW.key()) instanceof Map)) {
            throw new OptionValidationException(SINK_FLUSH_WINDOW.key() + " must be an object");
        }
        ReadonlyConfig config = ReadonlyConfig.fromMap(env);
        try {
            config.getOptional(SINK_FLUSH_INTERVAL);
        } catch (IllegalArgumentException e) {
            throw new OptionValidationException(
                    SINK_FLUSH_INTERVAL.key() + " must be an integer in milliseconds");
        }
        return config;
    }

    private static Map<String, Object> resolveTimerOptions(Map<String, Object> env) {
        Map<String, Object> timer = new HashMap<>();
        Object interval = valueAt(env, SINK_FLUSH_INTERVAL.key());
        if (interval != UNSET) {
            timer.put(SINK_FLUSH_INTERVAL.key(), interval);
        }

        String windowKey = SINK_FLUSH_WINDOW.key();
        Object window = valueAt(env, windowKey);
        if (window != UNSET && !(window instanceof Map)) {
            timer.put(windowKey, window);
            return timer;
        }
        Map<Object, Object> fields =
                window == UNSET ? new HashMap<>() : new HashMap<>((Map<?, ?>) window);
        for (String field : WINDOW_FIELDS) {
            Object value = valueAt(env, windowKey + "." + field);
            if (value != UNSET) {
                fields.put(field, value);
            }
        }
        if (window != UNSET || !fields.isEmpty()) {
            timer.put(windowKey, fields);
        }
        return timer;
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

    private static void removeOption(Map<?, ?> values, String path) {
        values.remove(path);
        for (int dot = path.lastIndexOf('.'); dot > 0; dot = path.lastIndexOf('.', dot - 1)) {
            String key = path.substring(0, dot);
            Object prefix = values.get(key);
            if (prefix instanceof Map) {
                replaceWithoutOption(values, key, (Map<?, ?>) prefix, path.substring(dot + 1));
            }
        }
    }

    @SuppressWarnings("unchecked")
    private static void replaceWithoutOption(
            Map<?, ?> values, String key, Map<?, ?> child, String path) {
        Map<Object, Object> copy = new HashMap<>(child);
        removeOption(copy, path);
        if (copy.isEmpty() && !child.isEmpty()) {
            values.remove(key);
        } else if (!copy.equals(child)) {
            ((Map<Object, Object>) values).put(key, copy);
        }
    }
}
