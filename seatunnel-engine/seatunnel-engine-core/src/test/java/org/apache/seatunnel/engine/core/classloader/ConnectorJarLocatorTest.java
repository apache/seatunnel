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

package org.apache.seatunnel.engine.core.classloader;

import org.apache.seatunnel.common.config.Common;

import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.IOException;
import java.net.URL;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Arrays;
import java.util.Collections;
import java.util.Optional;

class ConnectorJarLocatorTest {

    @TempDir Path recordedDir;

    @TempDir Path previousDir;

    @Test
    void testJarAtItsRecordedPathIsUsedAsIs() throws IOException {
        URL recorded = jarIn(recordedDir, "connector-fake-3.1.0.jar");
        jarIn(previousDir, "connector-fake-3.1.0.jar");

        Assertions.assertEquals(
                Optional.of(recorded),
                new ConnectorJarLocator(recordedDir, previousDir.toString()).locate(recorded));
    }

    @Test
    void testMissingJarIsTakenFromThePreviousVersionDirByFileName() throws IOException {
        URL recorded = recordedDir.resolve("connector-fake-3.1.0.jar").toUri().toURL();
        URL previous = jarIn(previousDir, "connector-fake-3.1.0.jar");

        Assertions.assertEquals(
                Optional.of(previous),
                new ConnectorJarLocator(recordedDir, previousDir.toString()).locate(recorded));
    }

    @Test
    void testFallbackIsLimitedToTheNodeConnectorDirectory() throws IOException {
        String name = previousDir.getFileName() + ".jar";
        URL previous = jarIn(previousDir, name);
        ConnectorJarLocator locator = new ConnectorJarLocator(previousDir.toString());
        URL connector = Common.connectorDir().resolve(name).toUri().toURL();
        URL other = recordedDir.resolve("connectors").resolve(name).toUri().toURL();

        Assertions.assertEquals(Optional.of(previous), locator.locate(connector));
        Assertions.assertEquals(
                Collections.singletonList(other), locator.missing(Arrays.asList(other, connector)));
        Assertions.assertFalse(
                locator.locate(new URL("file://other-host" + connector.getPath())).isPresent());
    }

    @Test
    void testJarOfAnotherVersionIsNotUsedInstead() throws IOException {
        URL recorded = recordedDir.resolve("connector-fake-3.1.0.jar").toUri().toURL();
        jarIn(previousDir, "connector-fake-3.0.0.jar");

        ConnectorJarLocator locator = new ConnectorJarLocator(recordedDir, previousDir.toString());
        Assertions.assertFalse(locator.locate(recorded).isPresent());
        Assertions.assertEquals(
                Collections.singletonList(recorded),
                locator.missing(Collections.singletonList(recorded)));
    }

    @Test
    void testMissingJarStaysMissingWithoutAPreviousVersionDir() throws IOException {
        URL recorded = recordedDir.resolve("connector-fake-3.1.0.jar").toUri().toURL();

        Assertions.assertFalse(new ConnectorJarLocator(null).locate(recorded).isPresent());
        Assertions.assertFalse(new ConnectorJarLocator(" ").locate(recorded).isPresent());
        Assertions.assertFalse(new ConnectorJarLocator(" ").getPreviousVersionDir().isPresent());
    }

    @Test
    void testARemoteJarIsNotReplacedByALocalFile() throws IOException {
        jarIn(previousDir, "connector-fake-3.1.0.jar");

        Assertions.assertFalse(
                new ConnectorJarLocator(recordedDir, previousDir.toString())
                        .locate(new URL("http://127.0.0.1:1/connector-fake-3.1.0.jar"))
                        .isPresent());
    }

    @Test
    void testADirectoryOfTheSameNameIsNotAJar() throws IOException {
        URL recorded = recordedDir.resolve("connector-fake-3.1.0.jar").toUri().toURL();
        Files.createDirectory(previousDir.resolve("connector-fake-3.1.0.jar"));

        Assertions.assertFalse(
                new ConnectorJarLocator(recordedDir, previousDir.toString())
                        .locate(recorded)
                        .isPresent());
    }

    @Test
    void testMissingListsOnlyTheJarsFoundInNeitherPlace() throws IOException {
        URL present = jarIn(recordedDir, "connector-console-3.1.0.jar");
        URL inPrevious = recordedDir.resolve("connector-fake-3.1.0.jar").toUri().toURL();
        jarIn(previousDir, "connector-fake-3.1.0.jar");
        URL nowhere = recordedDir.resolve("connector-jdbc-3.1.0.jar").toUri().toURL();

        Assertions.assertEquals(
                Collections.singletonList(nowhere),
                new ConnectorJarLocator(recordedDir, previousDir.toString())
                        .missing(Arrays.asList(present, inPrevious, nowhere)));
    }

    private static URL jarIn(Path dir, String name) throws IOException {
        return Files.createFile(dir.resolve(name)).toUri().toURL();
    }
}
