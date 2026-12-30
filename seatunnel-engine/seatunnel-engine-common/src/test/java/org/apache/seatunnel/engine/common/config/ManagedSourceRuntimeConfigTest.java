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

import org.apache.seatunnel.engine.common.config.server.ManagedSourceRuntimeConfig;

import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

import java.io.ByteArrayInputStream;
import java.io.FileInputStream;
import java.nio.charset.StandardCharsets;
import java.nio.file.Paths;

class ManagedSourceRuntimeConfigTest {

    @Test
    void shouldIsolateFeatureSwitchAndCreditsBetweenEngineInstances() {
        ManagedSourceRuntimeConfig pilot = new EngineConfig().getManagedSourceRuntimeConfig();
        ManagedSourceRuntimeConfig other = new EngineConfig().getManagedSourceRuntimeConfig();
        Assertions.assertNotSame(pilot, other);
        pilot.setEnabled(true);
        pilot.setAssignmentTrackerMaxEntries(1);
        Assertions.assertEquals(new ManagedSourceRuntimeConfig(), other);
    }

    @Test
    void shouldParseManagedSourceRuntimeLimits() throws Exception {
        String configPath =
                Paths.get(
                                ManagedSourceRuntimeConfigTest.class
                                        .getResource("/managed-source-runtime.yaml")
                                        .toURI())
                        .toString();
        SeaTunnelConfig seaTunnelConfig =
                new YamlSeaTunnelConfigBuilder(new FileInputStream(configPath)).build();

        ManagedSourceRuntimeConfig config =
                seaTunnelConfig.getEngineConfig().getManagedSourceRuntimeConfig();

        Assertions.assertTrue(config.isEnabled());
        Assertions.assertEquals(256, config.getReaderMailboxMaxCommands());
        Assertions.assertEquals(2_097_152L, config.getReaderMailboxMaxBytes());
        Assertions.assertEquals(8, config.getCoordinatorAsyncIoThreads());
        Assertions.assertEquals(16_777_216L, config.getAssignmentTrackerMaxBytes());
    }

    @Test
    void shouldChargeTheHeaderEvenWhenTheWindowIsEmpty() {
        ManagedSourceRuntimeConfig config = new ManagedSourceRuntimeConfig();
        long exact =
                config.getReaderReservedControlBytes()
                        + config.getMaxCommandPayloadBytes()
                        + ManagedSourceRuntimeConfig.COMMAND_HEADER_BYTES;
        config.setReaderMailboxMaxBytes(exact - 1);
        Assertions.assertThrows(IllegalArgumentException.class, config::validate);
        config.setReaderMailboxMaxBytes(exact);
        Assertions.assertDoesNotThrow(config::validate);
        config.setReaderMailboxMaxBytes(exact + 1);
        Assertions.assertDoesNotThrow(config::validate);
    }

    @Test
    void shouldEnforceWireLimitEvenWhenMailboxIsLarger() {
        ManagedSourceRuntimeConfig config = new ManagedSourceRuntimeConfig();
        config.setReaderMailboxMaxBytes(32L * 1024 * 1024);
        config.setMaxCommandPayloadBytes(16 * 1024 * 1024);
        Assertions.assertDoesNotThrow(config::validate);
        config.setMaxCommandPayloadBytes(16 * 1024 * 1024 + 1);
        IllegalArgumentException failure =
                Assertions.assertThrows(IllegalArgumentException.class, config::validate);
        Assertions.assertTrue(failure.getMessage().contains("wire limit"));
    }

    @Test
    void shouldReserveOneCompletionSlotPerAsyncWorker() {
        ManagedSourceRuntimeConfig config = new ManagedSourceRuntimeConfig();
        config.setReaderReservedControlCommands(3);
        config.setCoordinatorAsyncMaxConcurrency(4);

        IllegalArgumentException failure =
                Assertions.assertThrows(IllegalArgumentException.class, config::validate);

        Assertions.assertTrue(failure.getMessage().contains("coordinator async concurrency"));
    }

    @Test
    void shouldRejectRemovedConnectorAllowlistOption() {
        String yaml =
                "seatunnel:\n"
                        + "  engine:\n"
                        + "    managed-source-runtime:\n"
                        + "      enabled: true\n"
                        + "      connector-allowlist:\n"
                        + "        - FakeSource\n";

        IllegalArgumentException failure =
                Assertions.assertThrows(
                        IllegalArgumentException.class,
                        () ->
                                new YamlSeaTunnelConfigBuilder(
                                                new ByteArrayInputStream(
                                                        yaml.getBytes(StandardCharsets.UTF_8)))
                                        .build());

        Assertions.assertTrue(failure.getMessage().contains("connector-allowlist"));
    }
}
