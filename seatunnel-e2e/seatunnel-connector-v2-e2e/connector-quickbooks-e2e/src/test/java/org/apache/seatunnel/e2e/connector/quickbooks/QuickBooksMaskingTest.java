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

package org.apache.seatunnel.e2e.connector.quickbooks;

import org.apache.seatunnel.shade.com.typesafe.config.Config;
import org.apache.seatunnel.shade.com.typesafe.config.ConfigFactory;

import org.apache.seatunnel.core.starter.utils.ConfigBuilder;
import org.apache.seatunnel.core.starter.utils.ConfigShadeUtils;

import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

import java.util.Map;

class QuickBooksMaskingTest {
    @Test
    void masksFixtureTokenWithoutChangingSourceConfig() {
        Config config = ConfigFactory.parseResources("quickbooks_source_to_assert.conf");
        Map<String, Object> masked =
                ConfigBuilder.configDesensitization(
                        config.root().unwrapped(),
                        ConfigShadeUtils.getLogDesensitizationOptions(config));
        Assertions.assertFalse(masked.toString().contains("test-token"));
        Assertions.assertEquals(
                "test-token", config.getConfigList("source").get(0).getString("token"));
    }
}
