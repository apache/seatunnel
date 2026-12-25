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

package org.apache.seatunnel.core.starter.flink.execution;

import org.apache.seatunnel.api.common.JobContext;
import org.apache.seatunnel.lineage.LineageConfig;
import org.apache.seatunnel.lineage.LineageDataset;

import org.apache.flink.configuration.DeploymentOptions;
import org.apache.flink.runtime.jobgraph.JobGraph;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.flink.streaming.api.graph.StreamGraph;
import org.apache.flink.streaming.api.graph.StreamingJobGraphGenerator;

import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

import com.sun.net.httpserver.HttpServer;

import java.io.ByteArrayOutputStream;
import java.io.File;
import java.io.InputStream;
import java.io.ObjectOutputStream;
import java.net.InetSocketAddress;
import java.net.URI;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ArrayBlockingQueue;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.TimeUnit;
import java.util.jar.JarFile;

/**
 * Proves the JobManager loads the status hook from the shaded jar installed in {@code lib/}.
 *
 * <p>{@code StreamGraph} is not serializable. The client still builds it through {@link
 * FlinkLineageSupport#register}, which is the {@code execute(StreamGraph)} registration path, then
 * compiles the {@link JobGraph} Flink would submit. A forked JVM whose parent classpath is Flink
 * plus that copied jar deserializes the graph and runs it. The test classpath's unshaded lineage
 * classes are not on that JVM.
 */
class TestLineageSubmitIT {

    private static final String HOOK_CLASS =
            "org.apache.seatunnel.lineage.flink.LineageJobStatusHook";

    @Test
    @Timeout(value = 180, unit = TimeUnit.SECONDS)
    void executeStreamGraphReportsStartAndTerminalEvent() throws Exception {
        File shaded = shadedArtifact();
        Path flinkHome = Files.createTempDirectory("seatunnel-lineage-flink-home");
        Path installed = copyIntoLib(flinkHome, shaded);
        BlockingQueue<String> bodies = new ArrayBlockingQueue<>(8);
        HttpServer server = stubReceiver(bodies);
        server.start();
        try {
            String endpoint = "http://127.0.0.1:" + server.getAddress().getPort() + "/lineage";
            Path graphFile = flinkHome.resolve("job.graph");
            writeJobGraph(endpoint, graphFile);
            ChildResult child = runChild(jobManagerClasspath(installed), "execute", graphFile, 120);
            Assertions.assertTrue(
                    child.finished, "the JobManager JVM did not exit: " + child.output);
            Assertions.assertEquals(0, child.exitCode, child.output);
            Assertions.assertTrue(child.output.contains("EXECUTED"), child.output);
            Assertions.assertEquals(
                    installed.toFile().getCanonicalFile(),
                    codeSourceFile(child.output).getCanonicalFile());
            String first = bodies.poll(30, TimeUnit.SECONDS);
            String second = bodies.poll(60, TimeUnit.SECONDS);
            Assertions.assertNotNull(first, "the receiver got no lineage event");
            Assertions.assertNotNull(
                    second, "the receiver got no terminal lineage event: " + first);
            String delivered = first + "\n" + second;
            Assertions.assertTrue(delivered.contains("\"START\""), delivered);
            Assertions.assertTrue(delivered.contains("\"COMPLETE\""), delivered);
            Assertions.assertFalse(
                    delivered.contains("\"rowCount\""),
                    "hook COMPLETE must not carry output statistics: " + delivered);
            Assertions.assertNull(
                    bodies.poll(2, TimeUnit.SECONDS),
                    "the JobManager hook must emit exactly one COMPLETE");
        } finally {
            server.stop(0);
            deleteRecursively(flinkHome);
        }
    }

    @Test
    @Timeout(value = 180, unit = TimeUnit.SECONDS)
    void jobGraphWithoutTheLibJarCannotLoadTheHook() throws Exception {
        File shaded = shadedArtifact();
        Path flinkHome = Files.createTempDirectory("seatunnel-lineage-flink-home");
        copyIntoLib(flinkHome, shaded);
        BlockingQueue<String> bodies = new ArrayBlockingQueue<>(4);
        HttpServer server = stubReceiver(bodies);
        server.start();
        try {
            String endpoint = "http://127.0.0.1:" + server.getAddress().getPort() + "/lineage";
            Path graphFile = flinkHome.resolve("job.graph");
            writeJobGraph(endpoint, graphFile);
            ChildResult child = runChild(jobManagerClasspath(null), "missing-lib", graphFile, 60);
            Assertions.assertTrue(
                    child.finished, "the JobManager JVM did not exit: " + child.output);
            Assertions.assertNotEquals(0, child.exitCode, child.output);
            Assertions.assertTrue(
                    child.output.contains("ClassNotFoundException")
                            || child.output.contains("NoClassDefFoundError"),
                    child.output);
            Assertions.assertTrue(child.output.contains(HOOK_CLASS), child.output);
        } finally {
            server.stop(0);
            deleteRecursively(flinkHome);
        }
    }

    private static Path copyIntoLib(Path flinkHome, File shaded) throws Exception {
        Path lib = Files.createDirectories(flinkHome.resolve("lib"));
        Path installed = lib.resolve(shaded.getName());
        Files.copy(shaded.toPath(), installed);
        try (JarFile jarFile = new JarFile(installed.toFile(), false)) {
            Assertions.assertNotNull(
                    jarFile.getJarEntry(HOOK_CLASS.replace('.', '/') + ".class"),
                    "the jar installed in lib/ must contain the status hook");
        }
        return installed;
    }

    private static void writeJobGraph(String endpoint, Path graphFile) throws Exception {
        StreamExecutionEnvironment environment =
                StreamExecutionEnvironment.createLocalEnvironment(1);
        org.apache.flink.configuration.Configuration overrides =
                new org.apache.flink.configuration.Configuration();
        // The child process is the JobManager only. Successful COMPLETE is owned by the status
        // hook, which is the path this IT proves can be loaded from lib/. Attached submission is
        // used here so the JobManager still closes the run when no client remains to observe it.
        overrides.set(DeploymentOptions.ATTACHED, true);
        environment.configure(overrides);
        environment.fromElements(1).print();
        Map<String, Object> options = new LinkedHashMap<>();
        options.put(LineageConfig.ENABLED, true);
        options.put(LineageConfig.URL, endpoint);
        options.put(LineageConfig.TIMEOUT_MS, 2000);
        options.put(LineageConfig.RETRY_TIMES, 0);
        options.put(LineageConfig.HEARTBEAT_MIN_INTERVAL_MS, 0);
        LineageConfig config =
                FlinkLineageSupport.resolveConfig(
                        options,
                        Collections.<String, Object>emptyMap(),
                        Collections.<String, Object>emptyMap());
        StreamGraph streamGraph =
                FlinkLineageSupport.register(
                        environment,
                        config,
                        new JobContext(),
                        Collections.<LineageDataset>emptyList(),
                        Collections.singletonList(
                                LineageDataset.of("mysql://db", "warehouse.orders")),
                        "lineage-submit-it");
        Assertions.assertNotNull(streamGraph, "registration must return the graph to execute");
        Assertions.assertFalse(streamGraph.getJobStatusHooks().isEmpty());
        JobGraph jobGraph = StreamingJobGraphGenerator.createJobGraph(streamGraph);
        if (jobGraph.getJobStatusHooks().isEmpty()) {
            jobGraph.setJobStatusHooks(streamGraph.getJobStatusHooks());
        }
        try (ObjectOutputStream output = new ObjectOutputStream(Files.newOutputStream(graphFile))) {
            output.writeObject(jobGraph);
        }
    }

    private static List<String> jobManagerClasspath(Path shadedLib) {
        List<String> entries = new ArrayList<>();
        if (shadedLib != null) {
            entries.add(shadedLib.toAbsolutePath().toString());
        }
        for (String entry : System.getProperty("java.class.path").split(File.pathSeparator)) {
            if (entry.isEmpty() || excludedFromJobManagerClasspath(entry)) {
                continue;
            }
            entries.add(entry);
        }
        return entries;
    }

    /**
     * Drops the unshaded lineage modules and the starter jars that embed the hook. Those would
     * define it without the copied {@code lib/} jar. Flink and the test driver stay.
     */
    private static boolean excludedFromJobManagerClasspath(String entry) {
        String normalized = entry.replace('\\', '/');
        String name = new File(entry).getName();
        if (normalized.contains("/seatunnel-lineage-flink/")
                || normalized.contains("/seatunnel-lineage-openlineage/")
                || name.startsWith("seatunnel-lineage-flink")
                || name.startsWith("seatunnel-lineage-openlineage")) {
            return true;
        }
        if (normalized.contains("/seatunnel-lineage/target/")
                || name.matches("seatunnel-lineage-\\d.*\\.jar")) {
            return true;
        }
        // The starter jars shade the hook in. Keeping them would let deserialization
        // succeed without the copied lib jar.
        if (name.startsWith("seatunnel-flink-20-starter") && name.endsWith(".jar")) {
            return true;
        }
        if (name.startsWith("seatunnel-flink-starter-common") && name.endsWith(".jar")) {
            return true;
        }
        return "seatunnel-flink-starter.jar".equals(name);
    }

    private static ChildResult runChild(
            List<String> classpath, String mode, Path graphFile, long timeoutSeconds)
            throws Exception {
        Path argFile = Files.createTempFile("lineage-submit-", ".args");
        List<String> lines = new ArrayList<>();
        lines.add("-Dfile.encoding=UTF-8");
        lines.add("--add-opens=java.base/java.lang=ALL-UNNAMED");
        lines.add("--add-opens=java.base/java.net=ALL-UNNAMED");
        lines.add("--add-opens=java.base/java.nio=ALL-UNNAMED");
        lines.add("--add-opens=java.base/java.util=ALL-UNNAMED");
        lines.add("--add-opens=java.base/sun.nio.ch=ALL-UNNAMED");
        lines.add("-cp");
        lines.add(String.join(File.pathSeparator, classpath));
        lines.add(LineageSubmitDriver.class.getName());
        lines.add(mode);
        lines.add(graphFile.toAbsolutePath().toString());
        Files.write(argFile, lines, StandardCharsets.UTF_8);
        ProcessBuilder builder =
                new ProcessBuilder(
                        new File(System.getProperty("java.home"), "bin/java").getAbsolutePath(),
                        "@" + argFile.toAbsolutePath());
        builder.redirectErrorStream(true);
        return runProcess(builder, timeoutSeconds, argFile);
    }

    private static ChildResult runProcess(ProcessBuilder builder, long timeoutSeconds, Path argFile)
            throws Exception {
        Path outputFile = Files.createTempFile("lineage-submit-", ".log");
        Process process = null;
        try {
            builder.redirectOutput(outputFile.toFile());
            process = builder.start();
            boolean finished = process.waitFor(timeoutSeconds, TimeUnit.SECONDS);
            if (!finished) {
                process.destroyForcibly();
                Assertions.assertTrue(
                        process.waitFor(5, TimeUnit.SECONDS),
                        "the JobManager JVM could not be stopped");
            }
            String output = new String(Files.readAllBytes(outputFile), StandardCharsets.UTF_8);
            int exitCode = finished ? process.exitValue() : -1;
            return new ChildResult(finished, exitCode, output);
        } finally {
            try {
                if (process != null && process.isAlive()) {
                    process.destroyForcibly();
                    Assertions.assertTrue(
                            process.waitFor(5, TimeUnit.SECONDS),
                            "the JobManager JVM could not be stopped during cleanup");
                }
            } finally {
                Files.deleteIfExists(outputFile);
                Files.deleteIfExists(argFile);
            }
        }
    }

    private static File codeSourceFile(String output) throws Exception {
        String marker = "HOOK_CODESOURCE=";
        int start = output.indexOf(marker);
        Assertions.assertTrue(start >= 0, output);
        int end = output.indexOf('\n', start);
        String location =
                output.substring(start + marker.length(), end < 0 ? output.length() : end).trim();
        return new File(URI.create(location));
    }

    private static HttpServer stubReceiver(BlockingQueue<String> bodies) throws Exception {
        HttpServer server = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
        server.createContext(
                "/lineage",
                exchange -> {
                    ByteArrayOutputStream buffer = new ByteArrayOutputStream();
                    try (InputStream input = exchange.getRequestBody()) {
                        byte[] chunk = new byte[4096];
                        int read;
                        while ((read = input.read(chunk)) >= 0) {
                            buffer.write(chunk, 0, read);
                        }
                    }
                    bodies.add(buffer.toString(StandardCharsets.UTF_8));
                    exchange.sendResponseHeaders(204, -1);
                    exchange.close();
                });
        return server;
    }

    private static File shadedArtifact() {
        String classpath = System.getProperty("java.class.path");
        for (String entry : classpath.split(File.pathSeparator)) {
            if (!entry.contains("seatunnel-lineage-flink")) {
                continue;
            }
            File match = matchShaded(new File(entry).getParentFile());
            if (match != null) {
                return match;
            }
        }
        File match =
                matchShaded(
                        new File("../../../../seatunnel-lineage-flink/target").getAbsoluteFile());
        Assertions.assertNotNull(
                match, "seatunnel-lineage-flink shaded jar was not built; run package first");
        return match;
    }

    private static File matchShaded(File directory) {
        if (directory == null) {
            return null;
        }
        File[] candidates =
                directory.listFiles(
                        (dir, name) ->
                                name.startsWith("seatunnel-lineage-flink")
                                        && name.endsWith("-shaded.jar"));
        if (candidates == null) {
            return null;
        }
        for (File candidate : candidates) {
            if (candidate.isFile() && candidate.length() > 0) {
                return candidate;
            }
        }
        return null;
    }

    private static void deleteRecursively(Path root) throws java.io.IOException {
        if (!Files.exists(root)) {
            return;
        }
        List<Path> paths = new ArrayList<>();
        Files.walk(root).forEach(paths::add);
        for (int index = paths.size() - 1; index >= 0; index--) {
            Files.deleteIfExists(paths.get(index));
        }
    }

    private static final class ChildResult {
        private final boolean finished;
        private final int exitCode;
        private final String output;

        private ChildResult(boolean finished, int exitCode, String output) {
            this.finished = finished;
            this.exitCode = exitCode;
            this.output = output;
        }
    }
}
