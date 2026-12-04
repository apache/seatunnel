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

package org.apache.seatunnel.engine.e2e;

import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;
import org.testcontainers.containers.Container;

import java.io.IOException;

public class ConnectorPackageServiceIT extends ConnectorPackageServiceContainer {
    @Test
    public void testFakeSourceToConsoleSink() throws IOException, InterruptedException {
        Container.ExecResult execResult = executeSeaTunnelJob("/fakesource_to_console.conf");
        Assertions.assertEquals(0, execResult.getExitCode());
    }

    @Test
    public void testResubmitJobWithStoredConnectorJars() throws IOException, InterruptedException {
        // After this submission the server holds the connector jars of the job.
        Container.ExecResult firstResult = executeSeaTunnelJob("/fakesource_to_console.conf");
        Assertions.assertEquals(0, firstResult.getExitCode());

        // The jars stay tracked after the job finishes, so this submission takes the path for jars
        // that the server already holds. Only the job result is checked here; the reference counts
        // on that path are checked by ConnectorPackageServiceTest.
        Container.ExecResult secondResult = executeSeaTunnelJob("/fakesource_to_console.conf");
        Assertions.assertEquals(0, secondResult.getExitCode());
    }
}
