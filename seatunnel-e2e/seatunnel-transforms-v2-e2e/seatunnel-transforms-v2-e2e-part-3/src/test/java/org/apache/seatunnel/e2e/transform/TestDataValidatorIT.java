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
import java.util.Collections;

public class TestDataValidatorIT extends TestSuiteBase {

    @TestTemplate
    public void testDataValidatorWithValidData(TestContainer container)
            throws IOException, InterruptedException {
        Container.ExecResult execResult =
                container.executeJob("/data_validator/data_validator_valid.conf");
        Assertions.assertEquals(0, execResult.getExitCode());
    }

    @TestTemplate
    public void testDataValidatorWithSkipMode(TestContainer container)
            throws IOException, InterruptedException {
        Container.ExecResult execResult =
                container.executeJob("/data_validator/data_validator_skip.conf");
        Assertions.assertEquals(0, execResult.getExitCode());
    }

    @TestTemplate
    public void testDataValidatorWithFailMode(TestContainer container)
            throws IOException, InterruptedException {
        Container.ExecResult execResult =
                container.executeJob("/data_validator/data_validator_fail.conf");
        // Should fail due to validation errors
        Assertions.assertNotEquals(0, execResult.getExitCode());

        // Check for validation error messages in stderr
        String stderr = execResult.getStderr();
        Assertions.assertNotNull(stderr, "stderr should not be null");
        Assertions.assertTrue(
                stderr.contains("Validation failed") || stderr.contains("VALIDATION_FAILED"),
                "stderr should contain validation error message, but was: " + stderr);

        // Check for specific validation rule failure (NOT_NULL for name field)
        Assertions.assertTrue(
                stderr.contains("name") || stderr.contains("NOT_NULL") || stderr.contains("null"),
                "stderr should contain reference to name field validation failure, but was: "
                        + stderr);
    }

    @TestTemplate
    public void testDataValidatorRangePrecision(TestContainer container)
            throws IOException, InterruptedException {
        Container.ExecResult result =
                container.executeJob(
                        "/data_validator/data_validator_range_precision.conf",
                        Collections.singletonList("cliKind=RANGE"));
        Assertions.assertNotEquals(0, result.getExitCode());
        String output = result.getStdout() + result.getStderr();
        Assertions.assertTrue(output.contains("COMMON-38"), output);
        Assertions.assertTrue(
                output.contains("quoted_id: Value 1 exceeds maximum 0.99999999999999999"), output);
        Assertions.assertTrue(
                output.contains("numeric_id: Value 1 exceeds maximum 0.99999999999999999"), output);
        Assertions.assertTrue(
                output.contains("reference_id: Value 1 exceeds maximum 0.99999999999999999"),
                output);
        Assertions.assertTrue(
                output.contains("placeholder_id: Value 1 exceeds maximum 0.99999999999999999"),
                output);
    }

    @TestTemplate
    public void testDataValidatorWithRouteToTable(TestContainer container)
            throws IOException, InterruptedException {
        Container.ExecResult execResult =
                container.executeJob("/data_validator/data_validator_route_to_table.conf");
        Assertions.assertEquals(0, execResult.getExitCode());
    }

    @TestTemplate
    public void testDataValidatorWithRouteToTableAndDatabasePrefix(TestContainer container)
            throws IOException, InterruptedException {
        Container.ExecResult execResult =
                container.executeJob(
                        "/data_validator/data_validator_route_to_table_with_db_prefix.conf");
        Assertions.assertEquals(0, execResult.getExitCode());
    }

    @TestTemplate
    public void testDataValidatorWithUDF(TestContainer container)
            throws IOException, InterruptedException {
        Container.ExecResult execResult =
                container.executeJob("/data_validator/data_validator_email_udf.conf");
        Assertions.assertEquals(0, execResult.getExitCode());
    }

    /** Validates different tables with a transform level rule and per-table rules. */
    @TestTemplate
    public void testDataValidatorMultiTable(TestContainer container)
            throws IOException, InterruptedException {
        Container.ExecResult execResult =
                container.executeJob("/data_validator/data_validator_multi_table.conf");
        Assertions.assertEquals(0, execResult.getExitCode());
    }

    /** A transform configured only through {@code table_transform} entries must be accepted. */
    @TestTemplate
    public void testDataValidatorTableTransformOnly(TestContainer container)
            throws IOException, InterruptedException {
        Container.ExecResult execResult =
                container.executeJob("/data_validator/data_validator_table_transform_only.conf");
        Assertions.assertEquals(0, execResult.getExitCode());
    }

    /**
     * The global error handling policy must also reach the tables built from a {@code
     * table_transform} entry, so both tables route their invalid row to the error table.
     */
    @TestTemplate
    public void testDataValidatorRouteToTableWithTableTransform(TestContainer container)
            throws IOException, InterruptedException {
        Container.ExecResult execResult =
                container.executeJob(
                        "/data_validator/data_validator_route_to_table_with_table_transform.conf");
        Assertions.assertEquals(0, execResult.getExitCode());
    }
}
