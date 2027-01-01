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

import org.apache.seatunnel.e2e.common.container.TestContainer;

import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.TestTemplate;
import org.testcontainers.containers.Container;

import java.io.IOException;

public class TestCalciteIT extends TestSuiteBase {

    @TestTemplate
    public void testCalciteSelectWhere(TestContainer container)
            throws IOException, InterruptedException {
        Container.ExecResult result =
                container.executeJob("/calcite_transform/calcite_select_where.conf");
        Assertions.assertEquals(0, result.getExitCode());
    }

    @TestTemplate
    public void testCalciteBuiltinFunctions(TestContainer container)
            throws IOException, InterruptedException {
        Container.ExecResult result =
                container.executeJob("/calcite_transform/calcite_builtin_functions.conf");
        Assertions.assertEquals(0, result.getExitCode());
    }

    @TestTemplate
    public void testCalciteJson(TestContainer container) throws IOException, InterruptedException {
        Container.ExecResult result = container.executeJob("/calcite_transform/calcite_json.conf");
        Assertions.assertEquals(0, result.getExitCode());
    }

    @TestTemplate
    public void testCalciteNested(TestContainer container)
            throws IOException, InterruptedException {
        Container.ExecResult result =
                container.executeJob("/calcite_transform/calcite_nested.conf");
        Assertions.assertEquals(0, result.getExitCode());
    }

    /** Calcite cannot tell these MAP keys apart, so the job must fail and not drop an entry. */
    @TestTemplate
    public void testCalciteMapEqualTimeKeys(TestContainer container)
            throws IOException, InterruptedException {
        Container.ExecResult result =
                container.executeJob("/calcite_transform/calcite_map_equal_time_keys.conf");
        String output = result.getStdout() + result.getStderr();
        Assertions.assertNotEquals(0, result.getExitCode(), output);
        Assertions.assertTrue(
                output.contains(
                        "Column 'times' has a MAP with keys that Calcite cannot tell apart"),
                output);
    }

    @TestTemplate
    public void testCalciteMaskUdf(TestContainer container)
            throws IOException, InterruptedException {
        Container.ExecResult result =
                container.executeJob("/calcite_transform/calcite_mask_udf.conf");
        Assertions.assertEquals(0, result.getExitCode());
    }

    @TestTemplate
    public void testCalciteDesUdf(TestContainer container)
            throws IOException, InterruptedException {
        Container.ExecResult result =
                container.executeJob("/calcite_transform/calcite_des_udf.conf");
        Assertions.assertEquals(0, result.getExitCode());
    }

    /** A transform with a transform level rule and per-table rules must be accepted. */
    @TestTemplate
    public void testCalciteMultiTable(TestContainer container)
            throws IOException, InterruptedException {
        Container.ExecResult result =
                container.executeJob("/calcite_transform/calcite_multi_table.conf");
        Assertions.assertEquals(0, result.getExitCode());
    }

    /** A transform configured only through {@code table_transform} entries must be accepted. */
    @TestTemplate
    public void testCalciteTableTransformOnly(TestContainer container)
            throws IOException, InterruptedException {
        Container.ExecResult result =
                container.executeJob("/calcite_transform/calcite_table_transform_only.conf");
        Assertions.assertEquals(0, result.getExitCode());
    }
}
