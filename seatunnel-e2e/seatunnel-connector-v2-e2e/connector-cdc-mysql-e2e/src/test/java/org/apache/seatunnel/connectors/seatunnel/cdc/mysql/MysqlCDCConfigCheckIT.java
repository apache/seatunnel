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

package org.apache.seatunnel.connectors.seatunnel.cdc.mysql;

import org.apache.seatunnel.connectors.cdc.base.schema.SchemaChangeEventType;
import org.apache.seatunnel.e2e.common.TestSuiteBase;
import org.apache.seatunnel.e2e.common.container.EngineType;
import org.apache.seatunnel.e2e.common.container.TestContainer;
import org.apache.seatunnel.e2e.common.junit.DisabledOnContainer;
import org.apache.seatunnel.e2e.common.util.ContainerUtil;

import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.TestTemplate;
import org.junit.jupiter.api.io.TempDir;
import org.testcontainers.containers.Container;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;

@DisabledOnContainer(
        value = {},
        type = {EngineType.FLINK, EngineType.SPARK},
        disabledReason = "The configuration-only --check command is provided by Zeta")
public class MysqlCDCConfigCheckIT extends TestSuiteBase {

    private static final String CONFIG_RESOURCE = "/mysqlcdc_config_check.conf";
    private static final String CONTAINER_CONFIG_DIR = "/tmp/seatunnel/config/";

    @TempDir Path configDir;

    @TestTemplate
    public void testCheckValidatesSchemaChangeInclude(TestContainer container)
            throws IOException, InterruptedException {
        container.executeExtraCommands(
                engineContainer ->
                        ContainerUtil.copyConnectorJarToContainer(
                                engineContainer,
                                CONFIG_RESOURCE,
                                "seatunnel-connectors-v2",
                                "connector-",
                                "seatunnel",
                                "/tmp/seatunnel"));
        String validConfig =
                new String(
                        Files.readAllBytes(
                                ContainerUtil.getResourcesFile(CONFIG_RESOURCE).toPath()),
                        StandardCharsets.UTF_8);

        Container.ExecResult invalid =
                check(container, "invalid", validConfig.replace("add.column", "rename.tabble"));
        String invalidOutput = invalid.getStdout() + invalid.getStderr();
        Assertions.assertNotEquals(0, invalid.getExitCode(), invalidOutput);
        Assertions.assertTrue(
                invalidOutput.contains("option: schema-changes.include"), invalidOutput);
        Assertions.assertTrue(invalidOutput.contains("rename.tabble"), invalidOutput);
        Assertions.assertTrue(
                invalidOutput.contains("Valid names are: " + SchemaChangeEventType.validNames()),
                invalidOutput);

        Container.ExecResult valid = check(container, "valid", validConfig);
        Assertions.assertEquals(0, valid.getExitCode(), valid.getStdout() + valid.getStderr());

        Container.ExecResult missingUrl =
                check(container, "missing-url", validConfig.replaceFirst("(?m)^ *url = .*$", ""));
        String missingUrlOutput = missingUrl.getStdout() + missingUrl.getStderr();
        Assertions.assertNotEquals(0, missingUrl.getExitCode(), missingUrlOutput);
        Assertions.assertTrue(missingUrlOutput.contains("option: 'url'"), missingUrlOutput);
        Assertions.assertTrue(
                missingUrlOutput.contains("required option is not configured"), missingUrlOutput);
    }

    private Container.ExecResult check(TestContainer container, String variant, String config)
            throws IOException, InterruptedException {
        String configName = "mysqlcdc-config-check-" + variant + ".conf";
        Path localConfig =
                Files.write(configDir.resolve(configName), config.getBytes(StandardCharsets.UTF_8));
        String containerConfig = CONTAINER_CONFIG_DIR + configName;
        container.copyAbsolutePathToContainer(localConfig.toString(), containerConfig);
        return container.executeBaseCommand(new String[] {"--config", containerConfig, "--check"});
    }
}
