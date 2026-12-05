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

package org.apache.seatunnel.engine.e2e.console;

import org.apache.seatunnel.engine.e2e.SeaTunnelEngineContainer;

import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;
import org.testcontainers.containers.Container;
import org.testcontainers.containers.GenericContainer;
import org.testcontainers.utility.MountableFile;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.nio.file.StandardCopyOption;

import static org.apache.seatunnel.e2e.common.util.ContainerUtil.PROJECT_ROOT_PATH;

/**
 * Runs the packaged distribution on the quorum control plane.
 *
 * <p>The fixture replaces the packaged Hazelcast configuration with a single-process quorum
 * configuration, so the launch script starts one controller and one worker in the same JVM. The job
 * is submitted by the packaged client inside the container over the controller's engine RPC port,
 * which exercises the control plane the distribution selects by default.
 */
public class FakeSourceToConsoleQuorumIT extends SeaTunnelEngineContainer {

    private Path quorumConfig;

    /** The quorum control plane has no Hazelcast, so the thread map endpoint does not exist. */
    @Override
    protected boolean hasHazelcastRestThreadMap() {
        return false;
    }

    @Override
    protected void executeExtraCommands(GenericContainer<?> container)
            throws IOException, InterruptedException {
        Path template =
                Paths.get(
                        PROJECT_ROOT_PATH,
                        "seatunnel-e2e/seatunnel-engine-e2e/connector-console-seatunnel-e2e"
                                + "/src/test/resources/quorum-seatunnel.yaml");
        quorumConfig = Files.createTempFile("seatunnel-quorum-", ".yaml");
        Files.copy(template, quorumConfig, StandardCopyOption.REPLACE_EXISTING);
        container.withCopyFileToContainer(
                MountableFile.forHostPath(quorumConfig),
                Paths.get(SEATUNNEL_HOME, "config", "seatunnel.yaml").toString());
        super.executeExtraCommands(container);
    }

    @Override
    @AfterAll
    public void tearDown() throws Exception {
        super.tearDown();
        if (quorumConfig != null) {
            Files.deleteIfExists(quorumConfig);
        }
    }

    @Test
    public void testFakeSourceToConsoleSinkOnTheQuorumPlane()
            throws IOException, InterruptedException {
        Container.ExecResult execResult = executeSeaTunnelJob("/fakesource_to_console.conf");
        Assertions.assertEquals(0, execResult.getExitCode(), execResult.getStderr());
    }
}
