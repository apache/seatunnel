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
import org.apache.seatunnel.api.configuration.util.ConfigValidator;
import org.apache.seatunnel.api.signal.TimerFlushOptions;

import java.util.HashMap;
import java.util.Map;

/** Assembles the effective job environment before planning or applying client-side save modes. */
public final class JobEnvironmentConfig {
    private JobEnvironmentConfig() {}

    /** Builds the validation view used by configuration checks, without inserting defaults. */
    public static ReadonlyConfig validationView(ReadonlyConfig env) {
        return ReadonlyConfig.fromMap(TimerFlushOptions.normalizeTimerOptions(env.getSourceMap()));
    }

    /**
     * File settings override SDK settings. Required options such as job.mode must still be present
     * in the file even when the SDK supplied them.
     */
    public static Map<String, Object> mergeAndValidate(
            Map<String, Object> sdkEnv, Map<String, Object> fileEnv) {
        Map<String, Object> merged = TimerFlushOptions.merge(sdkEnv, fileEnv);
        ConfigValidator.of(validationView(ReadonlyConfig.fromMap(validationEnv(fileEnv, merged))))
                .validate(new EnvOptionRule().optionRule());
        return merged;
    }

    /**
     * Supply the parser with effective timer values while leaving SDK-only settings in JobConfig.
     */
    public static Map<String, Object> validationEnv(
            Map<String, Object> fileEnv, Map<String, Object> merged) {
        Map<String, Object> validationEnv = new HashMap<>(fileEnv);
        validationEnv.putAll(TimerFlushOptions.fromJobEnv(merged).getSourceMap());
        return validationEnv;
    }

    /** Checks options that may also be supplied directly by SDK jobs without a job file. */
    public static void validateSubmission(Map<String, Object> env) {
        TimerFlushOptions.validateTimerOptions(env);
    }
}
