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

package org.apache.seatunnel.engine.server;

import org.apache.seatunnel.engine.core.classloader.ConnectorJarLocator;
import org.apache.seatunnel.engine.core.job.ConnectorJarIdentifier;
import org.apache.seatunnel.engine.core.job.JobImmutableInformation;

import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.mockito.Mockito;

import com.hazelcast.internal.json.JsonArray;
import com.hazelcast.internal.json.JsonObject;

import java.io.IOException;
import java.net.URL;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;

class RunningJobJarCheckTest {

    @TempDir Path connectorDir;

    @TempDir Path previousDir;

    @Test
    void testSameNameJarOutsideTheConnectorDirectoryRemainsMissing() throws IOException {
        String name = "connector-fake-3.1.0.jar";
        Files.createFile(previousDir.resolve(name));
        URL connector = connectorDir.resolve(name).toUri().toURL();
        URL dependency = connectorDir.resolve("lib").resolve(name).toUri().toURL();
        JsonArray missing =
                RunningJobJarCheck.missingJars(
                        Arrays.asList(
                                job(1L, "connector", Collections.singletonList(connector)),
                                job(2L, "dependency", Collections.singletonList(dependency))),
                        new ConnectorJarLocator(connectorDir, previousDir.toString()));
        Assertions.assertEquals(1, missing.size());
        Assertions.assertEquals("2", missing.get(0).asObject().get("jobId").asString());
        Assertions.assertEquals(
                dependency.toString(), missing.get(0).asObject().get("jar").asString());
    }

    @Test
    void testListsTheJarsOfRunningJobsThatAreInNeitherPlace() throws IOException {
        URL present =
                Files.createFile(connectorDir.resolve("connector-console-3.1.0.jar"))
                        .toUri()
                        .toURL();
        URL inPrevious = connectorDir.resolve("connector-fake-3.1.0.jar").toUri().toURL();
        Files.createFile(previousDir.resolve("connector-fake-3.1.0.jar"));
        URL nowhere = connectorDir.resolve("connector-jdbc-3.1.0.jar").toUri().toURL();

        JsonArray missing =
                RunningJobJarCheck.missingJars(
                        Arrays.asList(
                                job(1L, "complete", Arrays.asList(present, inPrevious)),
                                job(2L, "incomplete", Arrays.asList(present, nowhere))),
                        new ConnectorJarLocator(connectorDir, previousDir.toString()));

        Assertions.assertEquals(1, missing.size());
        JsonObject entry = missing.get(0).asObject();
        Assertions.assertEquals("2", entry.get(RunningJobJarCheck.JOB_ID).asString());
        Assertions.assertEquals("incomplete", entry.get(RunningJobJarCheck.JOB_NAME).asString());
        Assertions.assertEquals(nowhere.toString(), entry.get(RunningJobJarCheck.JAR).asString());
    }

    @Test
    void testWithoutAPreviousVersionDirTheReplacedJarIsMissing() throws IOException {
        URL replaced = connectorDir.resolve("connector-fake-3.1.0.jar").toUri().toURL();
        Files.createFile(previousDir.resolve("connector-fake-3.1.0.jar"));
        List<JobImmutableInformation> jobs =
                Collections.singletonList(job(1L, "job", Collections.singletonList(replaced)));

        Assertions.assertEquals(
                1, RunningJobJarCheck.missingJars(jobs, new ConnectorJarLocator(null)).size());
        Assertions.assertEquals(
                0,
                RunningJobJarCheck.missingJars(
                                jobs, new ConnectorJarLocator(connectorDir, previousDir.toString()))
                        .size());
    }

    @Test
    void testJobsWithStoredJarsAreCheckedByTheirStoragePath() throws IOException {
        URL recorded = connectorDir.resolve("connector-jdbc-3.1.0.jar").toUri().toURL();
        Path storedJar = Files.createFile(connectorDir.resolve("stored-connector-jdbc.jar"));
        Path lostJar = connectorDir.resolve("stored-connector-fake.jar");
        JobImmutableInformation job = job(1L, "job", Collections.singletonList(recorded));
        List<ConnectorJarIdentifier> identifiers =
                Arrays.asList(stored(storedJar), stored(lostJar));
        Mockito.when(job.getPluginJarIdentifiers()).thenReturn(identifiers);

        JsonArray missing =
                RunningJobJarCheck.missingJars(
                        Collections.singletonList(job), new ConnectorJarLocator(null));

        Assertions.assertEquals(1, missing.size());
        Assertions.assertEquals(
                lostJar.toString(),
                missing.get(0).asObject().get(RunningJobJarCheck.JAR).asString());
    }

    @Test
    void testAJarSharedByTwoJobsIsListedForBoth() throws IOException {
        URL nowhere = connectorDir.resolve("connector-jdbc-3.1.0.jar").toUri().toURL();

        JsonArray missing =
                RunningJobJarCheck.missingJars(
                        Arrays.asList(
                                job(1L, "first", Collections.singletonList(nowhere)),
                                job(2L, "second", Collections.singletonList(nowhere))),
                        new ConnectorJarLocator(null));

        Assertions.assertEquals(2, missing.size());
    }

    private static ConnectorJarIdentifier stored(Path path) {
        ConnectorJarIdentifier identifier = Mockito.mock(ConnectorJarIdentifier.class);
        Mockito.when(identifier.getStoragePath()).thenReturn(path.toString());
        return identifier;
    }

    private static JobImmutableInformation job(long jobId, String name, List<URL> jars) {
        JobImmutableInformation job = Mockito.mock(JobImmutableInformation.class);
        Mockito.when(job.getJobId()).thenReturn(jobId);
        Mockito.when(job.getJobName()).thenReturn(name);
        Mockito.when(job.getPluginJarsUrls()).thenReturn(jars);
        Mockito.when(job.getPluginJarIdentifiers()).thenReturn(Collections.emptyList());
        return job;
    }
}
