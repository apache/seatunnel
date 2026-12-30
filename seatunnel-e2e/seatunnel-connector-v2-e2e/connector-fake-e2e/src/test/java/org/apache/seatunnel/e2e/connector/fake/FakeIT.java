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
import org.apache.seatunnel.e2e.common.container.TestContainerId;
import org.apache.seatunnel.e2e.common.junit.DisabledOnContainer;
import org.apache.seatunnel.e2e.common.junit.ReuseTestContainers;

import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.TestTemplate;
import org.testcontainers.containers.Container;

import java.io.IOException;
import java.util.Collections;

@ReuseTestContainers(TestContainerId.SEATUNNEL)
public class FakeIT extends TestSuiteBase {
    @TestTemplate
    public void testFakeConnector(TestContainer container)
            throws IOException, InterruptedException {
        if (container.identifier() == TestContainerId.SEATUNNEL) {
            SharedContainerTestSupport.assertSameContainer(container);
        }
        Container.ExecResult textWriteResult = container.executeJob("/fake_to_assert.conf");
        Assertions.assertEquals(0, textWriteResult.getExitCode());
        Container.ExecResult fakeWithRange =
                container.executeJob("/fake_to_assert_with_range.conf");
        Assertions.assertEquals(0, fakeWithRange.getExitCode());
        Container.ExecResult scaledDouble =
                container.executeJob("/fake_to_assert_with_double_scale.conf");
        Assertions.assertEquals(0, scaledDouble.getExitCode(), scaledDouble.getStderr());
        Container.ExecResult fakeWithTemplate =
                container.executeJob("/fake_to_assert_with_template.conf");
        Assertions.assertEquals(0, fakeWithTemplate.getExitCode());
        Container.ExecResult templateBounds =
                container.executeJob("/fake_to_assert_with_template_bounds.conf");
        Assertions.assertEquals(0, templateBounds.getExitCode(), templateBounds.getStderr());
        Container.ExecResult fakeComplex =
                container.executeJob("/fake_generic_row_type_to_assert.conf");
        Assertions.assertEquals(0, fakeWithTemplate.getExitCode());
        Container.ExecResult compatibleTableNameCase =
                container.executeJob(
                        "/fake_to_assert_with_compatible_source_and_result_table_name.conf");
        Assertions.assertEquals(0, compatibleTableNameCase.getExitCode());
    }

    @TestTemplate
    public void testAutoIncrementAcrossDatabases(TestContainer container)
            throws IOException, InterruptedException {
        Container.ExecResult result = container.executeJob("/fake_to_assert_auto_increment.conf");
        Assertions.assertEquals(0, result.getExitCode(), result.getStdout() + result.getStderr());
    }

    @TestTemplate
    @DisabledOnContainer(
            value = {},
            type = {EngineType.SPARK},
            disabledReason = "Spark translation does not support vector types")
    public void testBinaryVectorDimension(TestContainer container)
            throws IOException, InterruptedException {
        assertBinaryVectorDimension(container, "/fake_binary_vector_dimension.conf");
    }

    @TestTemplate
    @DisabledOnContainer(
            value = {},
            type = {EngineType.SPARK},
            disabledReason = "Spark translation does not support vector types")
    public void testBinaryVectorDimensionInTablesConfigs(TestContainer container)
            throws IOException, InterruptedException {
        assertBinaryVectorDimension(container, "/fake_binary_vector_table_dimension.conf");
    }

    private void assertBinaryVectorDimension(TestContainer container, String config)
            throws IOException, InterruptedException {
        Container.ExecResult valid =
                container.executeJob(config, Collections.singletonList("dimension=8"));
        Assertions.assertEquals(0, valid.getExitCode(), valid.getStdout() + valid.getStderr());

        for (int dimension : new int[] {7, 9}) {
            Container.ExecResult invalid =
                    container.executeJob(
                            config, Collections.singletonList("dimension=" + dimension));
            String output = invalid.getStdout() + invalid.getStderr();
            Assertions.assertNotEquals(0, invalid.getExitCode(), output);
            Assertions.assertTrue(output.contains("binary.vector.dimension"), output);
            Assertions.assertTrue(output.contains("positive multiple of 8"), output);
        }
    }
}
