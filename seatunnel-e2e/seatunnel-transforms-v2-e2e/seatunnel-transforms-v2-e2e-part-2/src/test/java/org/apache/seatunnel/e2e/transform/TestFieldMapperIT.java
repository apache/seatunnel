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

package org.apache.seatunnel.e2e.transform;

import org.apache.seatunnel.e2e.common.container.EngineType;
import org.apache.seatunnel.e2e.common.container.TestContainer;
import org.apache.seatunnel.e2e.common.junit.DisabledOnContainer;
import org.apache.seatunnel.e2e.common.util.ContainerUtil;

import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.TestTemplate;
import org.testcontainers.containers.Container;

import java.io.IOException;

import static org.apache.seatunnel.e2e.common.container.AbstractTestContainer.SEATUNNEL_HOME;

public class TestFieldMapperIT extends TestSuiteBase {

    @TestTemplate
    public void testFieldMapper(TestContainer container) throws IOException, InterruptedException {
        Container.ExecResult execResult =
                container.executeJob("/field_mapper_transform/field_mapper_transform.conf");
        Assertions.assertEquals(0, execResult.getExitCode());

        Container.ExecResult execResult1 =
                container.executeJob(
                        "/field_mapper_transform/field_mapper_transform_without_result_table.conf");
        Assertions.assertEquals(0, execResult1.getExitCode());
    }

    @TestTemplate
    public void testDuplicateOutputNames(TestContainer container)
            throws IOException, InterruptedException {
        Container.ExecResult result =
                container.executeJob("/field_mapper_transform/duplicate_output_names.conf");
        assertDuplicateOutput(result);
    }

    @TestTemplate
    @DisabledOnContainer(
            value = {},
            type = {EngineType.FLINK, EngineType.SPARK},
            disabledReason = "The configuration-only --check command is provided by Zeta")
    public void testConfigCheckWithMixedMappings(TestContainer container)
            throws IOException, InterruptedException {
        String resource = "/field_mapper_transform/check_mixed_mappings.conf";
        container.executeExtraCommands(
                engineContainer ->
                        ContainerUtil.copyConnectorJarToContainer(
                                engineContainer,
                                resource,
                                "seatunnel-connectors-v2",
                                "connector-",
                                "seatunnel",
                                SEATUNNEL_HOME));
        String path = SEATUNNEL_HOME + "config" + resource;
        container.copyFileToContainer(resource, path);

        // Only the fallback changes. Both explicit tables can still map a field to x.
        assertDuplicateOutput(checkMapping(container, path, "x"));
        Container.ExecResult valid = checkMapping(container, path, "y");
        Assertions.assertEquals(0, valid.getExitCode(), valid.getStdout() + valid.getStderr());
    }

    private Container.ExecResult checkMapping(TestContainer container, String path, String target)
            throws IOException, InterruptedException {
        return container.executeBaseCommand(
                new String[] {"--config", path, "--check", "-i", "second_target=" + target});
    }

    private void assertDuplicateOutput(Container.ExecResult result) {
        String output = result.getStdout() + result.getStderr();
        Assertions.assertNotEquals(0, result.getExitCode(), output);
        Assertions.assertTrue(
                output.contains("Duplicate output field 'x' in FieldMapper option 'field_mapper'"),
                output);
    }

    @TestTemplate
    public void testFieldMapperMultiTable(TestContainer container)
            throws IOException, InterruptedException {
        Container.ExecResult execResult =
                container.executeJob(
                        "/field_mapper_transform/field_mapper_transform_multi_table.conf");
        Assertions.assertEquals(0, execResult.getExitCode());
    }

    /** A transform configured only through {@code table_transform} entries must be accepted. */
    @TestTemplate
    public void testFieldMapperTableTransformOnly(TestContainer container)
            throws IOException, InterruptedException {
        Container.ExecResult execResult =
                container.executeJob(
                        "/field_mapper_transform/field_mapper_transform_table_transform_only.conf");
        Assertions.assertEquals(0, execResult.getExitCode());
    }
}
