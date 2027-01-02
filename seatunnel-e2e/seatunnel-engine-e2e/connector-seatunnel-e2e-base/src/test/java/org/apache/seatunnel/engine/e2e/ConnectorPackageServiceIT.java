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

import org.apache.seatunnel.shade.org.apache.commons.lang3.StringUtils;

import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;
import org.testcontainers.containers.Container;

import java.io.IOException;

public class ConnectorPackageServiceIT extends ConnectorPackageServiceContainer {

    /** Logged by a server that is told to store a connector jar whose file it already holds. */
    private static final String STORE_EXISTING_JAR_LOG = "File storage for an existing file";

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
        int storeExistingJarLogsBeforeResubmit = countStoreExistingJarLogs();

        // The jars stay tracked after the job finishes, so this submission only adds a reference
        // to them.
        Container.ExecResult secondResult = executeSeaTunnelJob("/fakesource_to_console.conf");
        Assertions.assertEquals(0, secondResult.getExitCode());

        // Had the server not found the reference counts of the first submission, it would have
        // stored the jars again and logged that the files are already there. The counts
        // themselves are checked by ConnectorPackageServiceTest.
        Assertions.assertEquals(
                storeExistingJarLogsBeforeResubmit,
                countStoreExistingJarLogs(),
                "The resubmission stored connector jars that the server already held");
    }

    /** Counts the {@link #STORE_EXISTING_JAR_LOG} lines that the server has logged so far. */
    private int countStoreExistingJarLogs() {
        return StringUtils.countMatches(getServerLogs(), STORE_EXISTING_JAR_LOG);
    }
}
