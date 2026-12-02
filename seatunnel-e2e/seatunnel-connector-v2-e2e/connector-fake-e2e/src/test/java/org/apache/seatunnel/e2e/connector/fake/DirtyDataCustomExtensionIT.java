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

package org.apache.seatunnel.e2e.connector.fake;

import org.apache.seatunnel.e2e.common.TestSuiteBase;
import org.apache.seatunnel.e2e.common.container.EngineType;
import org.apache.seatunnel.e2e.common.container.TestContainer;
import org.apache.seatunnel.e2e.common.junit.DisabledOnContainer;

import org.awaitility.Awaitility;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.TestTemplate;
import org.testcontainers.containers.Container;

import lombok.extern.slf4j.Slf4j;

import java.io.IOException;
import java.time.Duration;
import java.util.regex.Pattern;

/**
 * Integration tests for dirty data extension points on Flink and Spark engines:
 *
 * <ul>
 *   <li>{@link #testCustomCollectorViaSPI} — verifies that a custom {@code
 *       DirtyRecordCollectorProvider} registered via SPI is discovered and used at runtime.
 *   <li>{@link #testCustomValidatorDefinition} — verifies that a custom {@code DirtyDataValidator}
 *       registered via SPI can define "what counts as dirty" before the write happens.
 * </ul>
 *
 * Both tests use the FakeSource → TestSingleTableSink pipeline with configuration in {@code env}.
 */
@Slf4j
@DisabledOnContainer(
        value = {},
        type = {EngineType.SEATUNNEL},
        disabledReason = "Dirty data collector framework is integrated on Flink and Spark engines.")
public class DirtyDataCustomExtensionIT extends TestSuiteBase {

    @TestTemplate
    public void testCustomCollectorViaSPI(TestContainer container)
            throws IOException, InterruptedException {
        DirtyDataTestExtensions.installExtensionJar(container);
        String previousServerLogs = container.getServerLogs();
        Container.ExecResult result =
                container.executeJob("/fake_to_console_custom_collector.conf");

        String stderr = result.getStderr();
        log.info("Custom collector test exit code: {}", result.getExitCode());
        Assertions.assertEquals(
                0, result.getExitCode(), "Job should complete successfully: stderr=" + stderr);

        Awaitility.await()
                .atMost(Duration.ofSeconds(10))
                .untilAsserted(
                        () -> {
                            String allLogs =
                                    DirtyDataCollectionIT.currentExecutionLogs(
                                            result, previousServerLogs, container.getServerLogs());
                            Assertions.assertTrue(
                                    Pattern.compile(
                                                    "\\[CountingCollector\\] total dirty records=50(?!\\d)")
                                            .matcher(allLogs)
                                            .find(),
                                    "Missing actual SPI collection count from this execution: "
                                            + allLogs);
                        });
    }

    @TestTemplate
    public void testCustomValidatorDefinition(TestContainer container)
            throws IOException, InterruptedException {
        DirtyDataTestExtensions.installExtensionJar(container);
        String previousServerLogs = container.getServerLogs();
        Container.ExecResult result =
                container.executeJob("/fake_to_console_custom_validator.conf");

        String stderr = result.getStderr();
        log.info("Custom validator test exit code: {}", result.getExitCode());
        Assertions.assertEquals(
                0, result.getExitCode(), "Job should complete successfully: stderr=" + stderr);

        Awaitility.await()
                .atMost(Duration.ofSeconds(10))
                .untilAsserted(
                        () -> {
                            String allLogs =
                                    DirtyDataCollectionIT.currentExecutionLogs(
                                            result, previousServerLogs, container.getServerLogs());
                            DirtyDataCollectionIT.assertCollectedRows(allLogs, 30);
                            Assertions.assertTrue(
                                    allLogs.contains("[AlwaysDirtyValidator]"),
                                    "Expected custom validator output from this execution: "
                                            + allLogs);
                        });
    }
}
