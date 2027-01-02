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
import org.apache.seatunnel.api.options.EnvCommonOptions;
import org.apache.seatunnel.api.options.EnvOptionRule;

import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

import java.util.HashMap;
import java.util.Map;
import java.util.Optional;

public class EnvOptionRuleTest {
    @Test
    public void testGetEnvOptionRules() throws Exception {
        OptionRule envOptionRules = new EnvOptionRule().optionRule();
        Assertions.assertNotNull(envOptionRules);
        Assertions.assertTrue(
                envOptionRules
                        .getOptionalOptions()
                        .contains(EnvCommonOptions.CHECKPOINT_MAX_RETAINED));
    }

    @Test
    public void testCheckpointMaxRetainedRuleAndParsing() {
        OptionRule envOptionRules = new EnvOptionRule().optionRule();

        Map<String, Object> valid = new HashMap<>();
        valid.put(EnvCommonOptions.JOB_MODE.key(), "STREAMING");
        valid.put(EnvCommonOptions.CHECKPOINT_MAX_RETAINED.key(), 5);
        ReadonlyConfig validConfig = ReadonlyConfig.fromMap(valid);
        Assertions.assertDoesNotThrow(
                () -> ConfigValidator.validateUnknownKeys(validConfig, envOptionRules, "env"));
        Assertions.assertEquals(
                Optional.of(5), validConfig.getOptional(EnvCommonOptions.CHECKPOINT_MAX_RETAINED));

        Map<String, Object> invalid = new HashMap<>();
        invalid.put(EnvCommonOptions.CHECKPOINT_MAX_RETAINED.key(), "not-a-number");
        Assertions.assertThrows(
                IllegalArgumentException.class,
                () ->
                        ReadonlyConfig.fromMap(invalid)
                                .getOptional(EnvCommonOptions.CHECKPOINT_MAX_RETAINED));
    }
}
