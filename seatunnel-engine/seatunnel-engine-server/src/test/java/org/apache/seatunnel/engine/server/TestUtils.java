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

import org.apache.seatunnel.shade.com.google.common.collect.ImmutableMap;
import org.apache.seatunnel.shade.com.google.common.collect.Sets;
import org.apache.seatunnel.shade.com.typesafe.config.Config;
import org.apache.seatunnel.shade.com.typesafe.config.ConfigFactory;
import org.apache.seatunnel.shade.org.apache.commons.lang3.tuple.ImmutablePair;

import org.apache.seatunnel.api.common.JobContext;
import org.apache.seatunnel.api.configuration.ReadonlyConfig;
import org.apache.seatunnel.api.table.catalog.CatalogTable;
import org.apache.seatunnel.api.table.catalog.Column;
import org.apache.seatunnel.api.table.catalog.PhysicalColumn;
import org.apache.seatunnel.api.table.catalog.TableIdentifier;
import org.apache.seatunnel.api.table.catalog.TablePath;
import org.apache.seatunnel.api.table.catalog.TableSchema;
import org.apache.seatunnel.api.table.type.BasicType;
import org.apache.seatunnel.common.config.Common;
import org.apache.seatunnel.common.config.DeployMode;
import org.apache.seatunnel.common.utils.ReflectionUtils;
import org.apache.seatunnel.connectors.seatunnel.console.sink.ConsoleSink;
import org.apache.seatunnel.connectors.seatunnel.fake.source.FakeSource;
import org.apache.seatunnel.engine.common.config.JobConfig;
import org.apache.seatunnel.engine.common.utils.IdGenerator;
import org.apache.seatunnel.engine.core.dag.actions.Action;
import org.apache.seatunnel.engine.core.dag.actions.SinkAction;
import org.apache.seatunnel.engine.core.dag.actions.SourceAction;
import org.apache.seatunnel.engine.core.dag.logical.LogicalDag;
import org.apache.seatunnel.engine.core.dag.logical.LogicalDagGenerator;
import org.apache.seatunnel.engine.core.dag.logical.LogicalEdge;
import org.apache.seatunnel.engine.core.dag.logical.LogicalVertex;
import org.apache.seatunnel.engine.core.parse.MultipleTableJobConfigParser;
import org.apache.seatunnel.engine.server.process.JobProcessBackend;
import org.apache.seatunnel.engine.server.process.launcher.JobProcessLauncher;

import java.io.File;
import java.io.IOException;
import java.net.InetSocketAddress;
import java.net.MalformedURLException;
import java.net.ServerSocket;
import java.net.URL;
import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Set;
import java.util.concurrent.ThreadLocalRandom;

public class TestUtils {
    /**
     * Temporarily bind an isolated backend to the same cluster member used by a thread-mode test.
     */
    public static AutoCloseable useProcessBackend(
            TaskExecutionService service, JobProcessBackend backend) {
        Object previous =
                ReflectionUtils.getField(service, TaskExecutionService.class, "execution")
                        .orElseThrow();
        ReflectionUtils.setField(
                service,
                TaskExecutionService.class,
                "execution",
                WorkerExecution.isolated(backend));
        return () ->
                ReflectionUtils.setField(
                        service, TaskExecutionService.class, "execution", previous);
    }

    // ServerSocket(0) selects from the OS ephemeral port range. Reusing that port as the base of a
    // Hazelcast range creates a race with outbound connections, especially on Windows CI.
    private static final int MIN_TEST_PORT = 10000;
    private static final int MAX_TEST_PORT = 30000;
    private static final int MAX_PORT_ALLOCATION_ATTEMPTS = 1000;
    private static final List<int[]> ALLOCATED_PORT_RANGES = new ArrayList<>();

    /** Use the same long-classpath handling as a job JVM, preserving the worker trace file. */
    public static Process startWorker(ProcessBuilder builder) throws IOException {
        return File.separatorChar == '\\'
                ? JobProcessLauncher.startWindows(builder)
                : builder.start();
    }

    public static String getResource(String confFile) {
        return System.getProperty("user.dir") + "/src/test/resources/" + confFile;
    }

    public static int getAvailablePort() {
        return getAvailablePort(1);
    }

    public static synchronized int getAvailablePort(int portCount) {
        if (portCount <= 0 || portCount > MAX_TEST_PORT - MIN_TEST_PORT + 1) {
            throw new IllegalArgumentException("Invalid port count: " + portCount);
        }
        for (int i = 0; i < MAX_PORT_ALLOCATION_ATTEMPTS; i++) {
            int port = getRandomTestPort(portCount);
            if (isAvailablePortRange(port, portCount)) {
                ALLOCATED_PORT_RANGES.add(new int[] {port, port + portCount - 1});
                return port;
            }
        }
        throw new IllegalStateException("Failed to allocate an available port range");
    }

    private static int getRandomTestPort(int portCount) {
        return ThreadLocalRandom.current().nextInt(MIN_TEST_PORT, MAX_TEST_PORT - portCount + 2);
    }

    private static boolean isAvailablePortRange(int port, int portCount) {
        if (port < MIN_TEST_PORT || port > MAX_TEST_PORT - portCount + 1) {
            return false;
        }
        int rangeEnd = port + portCount - 1;
        for (int[] allocatedPortRange : ALLOCATED_PORT_RANGES) {
            if (port <= allocatedPortRange[1] && rangeEnd >= allocatedPortRange[0]) {
                return false;
            }
        }
        for (int currentPort = port; currentPort <= rangeEnd; currentPort++) {
            if (!isBindablePort(currentPort)) {
                return false;
            }
        }
        return true;
    }

    private static boolean isBindablePort(int port) {
        try (ServerSocket socket = new ServerSocket()) {
            socket.setReuseAddress(false);
            socket.bind(new InetSocketAddress(port));
            return true;
        } catch (Exception e) {
            return false;
        }
    }

    public static LogicalDag getTestLogicalDag(JobContext jobContext, JobConfig config)
            throws MalformedURLException {
        IdGenerator idGenerator = new IdGenerator();
        Config fakeSourceConfig =
                ConfigFactory.parseMap(
                        Collections.singletonMap(
                                "schema",
                                Collections.singletonMap(
                                        "fields", ImmutableMap.of("id", "int", "name", "string"))));
        FakeSource fakeSource = new FakeSource(ReadonlyConfig.fromConfig(fakeSourceConfig));
        fakeSource.setJobContext(jobContext);

        Action fake =
                new SourceAction<>(
                        idGenerator.getNextId(),
                        "fake",
                        fakeSource,
                        Sets.newHashSet(new URL("file:///fake.jar")),
                        Collections.emptySet());
        fake.setParallelism(3);
        LogicalVertex fakeVertex = new LogicalVertex(fake.getId(), fake, 3);

        List<Column> columns = new ArrayList<>();
        columns.add(PhysicalColumn.of("id", BasicType.INT_TYPE, 11L, 0, true, 111, ""));

        CatalogTable catalogTable =
                CatalogTable.of(
                        TableIdentifier.of("default", TablePath.DEFAULT),
                        TableSchema.builder().columns(columns).build(),
                        new HashMap<>(),
                        Collections.emptyList(),
                        "fake");

        ConsoleSink consoleSink =
                new ConsoleSink(catalogTable, ReadonlyConfig.fromMap(new HashMap<>()));
        consoleSink.setJobContext(jobContext);
        Action console =
                new SinkAction<>(
                        idGenerator.getNextId(),
                        "console",
                        consoleSink,
                        Sets.newHashSet(new URL("file:///console.jar")),
                        Collections.emptySet());
        console.setParallelism(3);
        LogicalVertex consoleVertex = new LogicalVertex(console.getId(), console, 3);

        LogicalEdge edge = new LogicalEdge(fakeVertex, consoleVertex);

        LogicalDag logicalDag = new LogicalDag(config, idGenerator);
        logicalDag.addLogicalVertex(fakeVertex);
        logicalDag.addLogicalVertex(consoleVertex);
        logicalDag.addEdge(edge);
        return logicalDag;
    }

    public static String getClusterName(String testClassName) {
        return System.getProperty("user.name") + "_" + testClassName;
    }

    public static LogicalDag createTestLogicalPlan(
            String jobConfigFile, String jobName, Long jobId) {
        Common.setDeployMode(DeployMode.CLIENT);
        JobContext jobContext = new JobContext(jobId);
        String filePath = TestUtils.getResource(jobConfigFile);
        JobConfig jobConfig = new JobConfig();
        jobConfig.setName(jobName);
        jobConfig.setJobContext(jobContext);

        IdGenerator idGenerator = new IdGenerator();
        ImmutablePair<List<Action>, Set<URL>> immutablePair =
                new MultipleTableJobConfigParser(filePath, idGenerator, jobConfig).parse(null);

        LogicalDagGenerator logicalDagGenerator =
                new LogicalDagGenerator(immutablePair.getLeft(), jobConfig, idGenerator);
        return logicalDagGenerator.generate();
    }
}
