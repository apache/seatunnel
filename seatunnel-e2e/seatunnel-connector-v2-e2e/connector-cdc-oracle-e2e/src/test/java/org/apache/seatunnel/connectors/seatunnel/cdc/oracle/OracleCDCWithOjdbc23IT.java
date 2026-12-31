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

package org.apache.seatunnel.connectors.seatunnel.cdc.oracle;

import org.apache.seatunnel.e2e.common.TestResource;
import org.apache.seatunnel.e2e.common.container.AbstractTestContainer;
import org.apache.seatunnel.e2e.common.container.ContainerExtendedFactory;
import org.apache.seatunnel.e2e.common.container.EngineType;
import org.apache.seatunnel.e2e.common.container.TestContainer;
import org.apache.seatunnel.e2e.common.junit.DisabledOnContainer;
import org.apache.seatunnel.e2e.common.junit.TestContainerExtension;

import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.TestTemplate;
import org.testcontainers.containers.Container;
import org.testcontainers.lifecycle.Startables;

import lombok.extern.slf4j.Slf4j;

import java.util.stream.Stream;

/**
 * Runs the SCN gap detection job of {@link OracleCDCIT} with the ojdbc 23 driver from issue #13914,
 * which fails the old SCN time conversion with ORA-18716. The driver is a container-wide plugin
 * dependency, so it needs its own engine container.
 */
@Slf4j
@DisabledOnContainer(
        value = {},
        type = {EngineType.SPARK, EngineType.FLINK},
        disabledReason = "The SCN gap detection log is read from the zeta server log.")
public class OracleCDCWithOjdbc23IT extends AbstractOracleCDCIT implements TestResource {

    private static final String DRIVER_JAR = "ojdbc11-23.26.3.0.0.jar";
    private static final String DRIVER_URL =
            "https://repo1.maven.org/maven2/com/oracle/database/jdbc/ojdbc11/23.26.3.0.0/"
                    + DRIVER_JAR;

    @TestContainerExtension
    protected final ContainerExtendedFactory extendedFactory =
            container -> {
                Container.ExecResult download =
                        container.execInContainer(
                                "bash",
                                "-c",
                                "mkdir -p "
                                        + ORACLE_CDC_PLUGIN_LIB
                                        + " && cd "
                                        + ORACLE_CDC_PLUGIN_LIB
                                        + " && wget -q "
                                        + DRIVER_URL);
                Assertions.assertEquals(0, download.getExitCode(), download.getStderr());

                // The job can only load the Oracle driver under test
                Container.ExecResult drivers =
                        container.execInContainer(
                                "bash",
                                "-c",
                                "find "
                                        + AbstractTestContainer.SEATUNNEL_HOME
                                        + " -name 'ojdbc*.jar'");
                Assertions.assertEquals(
                        ORACLE_CDC_PLUGIN_LIB + "/" + DRIVER_JAR, drivers.getStdout().trim());
            };

    @BeforeAll
    @Override
    public void startUp() throws Exception {
        log.info("Starting Oracle containers...");
        Startables.deepStart(Stream.of(ORACLE_CONTAINER)).join();
        log.info("Oracle containers are started.");
        createAndInitialize("column_type_test", ADMIN_USER, ADMIN_PWD);
    }

    @AfterAll
    @Override
    public void tearDown() throws Exception {
        ORACLE_CONTAINER.stop();
    }

    @TestTemplate
    public void testScnGapDetectionWithOjdbc23(TestContainer container) throws Exception {
        OracleCDCIT.checkScnGapDetection(
                container, "/oraclecdc_to_oracle_with_scn_gap_detection.conf");
    }
}
