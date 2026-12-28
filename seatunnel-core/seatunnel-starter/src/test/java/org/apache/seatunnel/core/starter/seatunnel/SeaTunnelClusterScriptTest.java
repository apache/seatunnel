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

package org.apache.seatunnel.core.starter.seatunnel;

import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.condition.EnabledOnOs;
import org.junit.jupiter.api.condition.OS;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;

import java.io.ByteArrayOutputStream;
import java.io.InputStream;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.concurrent.TimeUnit;

@EnabledOnOs({OS.LINUX, OS.MAC})
public class SeaTunnelClusterScriptTest {

    @TempDir private Path temporaryDirectory;

    /**
     * Checks that application target parsing loads the same platform selected by Java arguments.
     */
    @ParameterizedTest
    @CsvSource({"--target,KUBERNETES", "-t=,kubernetes"})
    public void testApplicationScriptLoadsSelectedPlatformAndPreservesArguments(
            String targetOption, String target) throws Exception {
        Path appDirectory = createMinimalDistribution();
        Path script = Paths.get("src/main/bin/seatunnel-application.sh");
        if (!Files.exists(script)) {
            script =
                    Paths.get(
                            "seatunnel-core/seatunnel-starter/src/main/bin/seatunnel-application.sh");
        }
        Path launcher = appDirectory.resolve("bin/seatunnel-application.sh");
        Files.copy(script, launcher);
        Path capturedArguments = temporaryDirectory.resolve("application-java-args.txt");
        Path fakeJavaDirectory = createFakeJava(capturedArguments);
        List<String> arguments = new ArrayList<>();
        arguments.add("submit");
        if (targetOption.endsWith("=")) {
            arguments.add(targetOption + target);
        } else {
            arguments.add(targetOption);
            arguments.add(target);
        }
        arguments.addAll(
                Arrays.asList(
                        "-c",
                        "job config.conf",
                        "-a",
                        "application.config",
                        "-Dapplication.worker-count=3"));
        List<String> command = new ArrayList<>(Arrays.asList("/bin/bash", launcher.toString()));
        command.addAll(arguments);
        ProcessBuilder builder = new ProcessBuilder(command);
        builder.environment().put("JAVA_HOME", "");
        builder.environment()
                .put(
                        "PATH",
                        fakeJavaDirectory + ":" + builder.environment().getOrDefault("PATH", ""));
        builder.environment().put("CAPTURE_FILE", capturedArguments.toString());
        Process process = builder.start();
        try {
            Assertions.assertTrue(process.waitFor(10, TimeUnit.SECONDS));
            Assertions.assertEquals(0, process.exitValue());
        } finally {
            process.destroyForcibly();
        }
        List<String> captured = Files.readAllLines(capturedArguments, StandardCharsets.UTF_8);
        String classpath = captured.get(captured.indexOf("-cp") + 1);
        String platform = target.toLowerCase(Locale.ROOT);
        Assertions.assertTrue(classpath.contains("/resource-managers/" + platform + "/*"));
        // Server configuration files must not leak into the client JVM through the classpath.
        Assertions.assertFalse(classpath.contains(appDirectory.resolve("config").toString()));
        int main =
                captured.indexOf(
                        "org.apache.seatunnel.core.starter.seatunnel.SeaTunnelApplication");
        Assertions.assertEquals(arguments, captured.subList(main + 1, captured.size()));
    }

    /**
     * Verifies that cluster startup publishes the distribution home to Java system properties.
     *
     * <p>The server uses these properties to resolve connector metadata and connector jars when
     * jobs are submitted through cluster-side paths such as REST.
     */
    @Test
    public void testClusterScriptPassesSeatunnelHomeToServerJvm() throws Exception {
        Path appDirectory = createMinimalDistribution();
        List<String> arguments = runClusterScript(appDirectory, null);

        Assertions.assertTrue(
                arguments.contains("-Dseatunnel.home=" + appDirectory),
                "seatunnel.home should default to the script distribution directory");
        Assertions.assertTrue(
                arguments.contains("-DSEATUNNEL_HOME=" + appDirectory),
                "SEATUNNEL_HOME should default to the script distribution directory");
    }

    /**
     * Verifies that the quorum controller launcher starts the controller class with the
     * distribution configuration instead of the Hazelcast cluster entry point.
     */
    @Test
    public void testQuorumControllerScriptLaunchesTheControllerClass() throws Exception {
        Path appDirectory = createMinimalDistribution();
        Path launcher = appDirectory.resolve("bin/seatunnel-quorum-controller.sh");
        Files.copy(locateScript("seatunnel-quorum-controller.sh"), launcher);

        Path capturedArguments = temporaryDirectory.resolve("quorum-java-args.txt");
        Path fakeJavaDirectory = createFakeJava(capturedArguments);
        Path configFile = appDirectory.resolve("config/seatunnel.yaml");
        ProcessBuilder builder = new ProcessBuilder("/bin/bash", launcher.toString());
        builder.directory(temporaryDirectory.resolve("working-dir").toFile());
        Map<String, String> environment = builder.environment();
        environment.put(
                "PATH",
                fakeJavaDirectory
                        + System.getProperty("path.separator")
                        + environment.getOrDefault("PATH", ""));
        environment.put("CAPTURE_FILE", capturedArguments.toString());
        environment.put("SEATUNNEL_CONFIG", configFile.toString());
        environment.remove("JAVA_OPTS");

        Process process = builder.start();
        try {
            Assertions.assertTrue(process.waitFor(10, TimeUnit.SECONDS));
            Assertions.assertEquals(0, process.exitValue());
        } finally {
            process.destroyForcibly();
        }

        List<String> arguments = Files.readAllLines(capturedArguments, StandardCharsets.UTF_8);
        Assertions.assertTrue(arguments.contains("-Dseatunnel.home=" + appDirectory));
        Assertions.assertTrue(arguments.contains("-Dseatunnel.config=" + configFile));
        Assertions.assertEquals(
                "org.apache.seatunnel.core.starter.seatunnel.SeaTunnelQuorumController",
                arguments.get(arguments.size() - 1));
        String classpath = arguments.get(arguments.indexOf("-cp") + 1);
        Assertions.assertTrue(
                classpath.contains(appDirectory.resolve("lib").toString() + "/*"),
                "The controller should see every jar in the distribution lib directory");
        Assertions.assertTrue(
                classpath.contains(
                        appDirectory.resolve("starter/seatunnel-starter.jar").toString()),
                "The controller should load its own starter classes");
    }

    /** Verifies that the controller launcher refuses to start without a configuration file. */
    @Test
    public void testQuorumControllerScriptRefusesAMissingConfigFile() throws Exception {
        Path appDirectory = createMinimalDistribution();
        Path launcher = appDirectory.resolve("bin/seatunnel-quorum-controller.sh");
        Files.copy(locateScript("seatunnel-quorum-controller.sh"), launcher);
        Path missingConfig = temporaryDirectory.resolve("absent-seatunnel.yaml");

        ProcessBuilder builder = new ProcessBuilder("/bin/bash", launcher.toString());
        builder.directory(temporaryDirectory.resolve("working-dir").toFile());
        builder.redirectErrorStream(true);
        builder.environment().put("SEATUNNEL_CONFIG", missingConfig.toString());
        Process process = builder.start();
        try {
            Assertions.assertTrue(process.waitFor(10, TimeUnit.SECONDS));
            Assertions.assertEquals(1, process.exitValue());
            String output =
                    new String(readAllBytes(process.getInputStream()), StandardCharsets.UTF_8);
            Assertions.assertTrue(output.contains("does not exist"), output);
        } finally {
            process.destroyForcibly();
        }
    }

    private static byte[] readAllBytes(InputStream input) throws Exception {
        ByteArrayOutputStream buffer = new ByteArrayOutputStream();
        byte[] chunk = new byte[1024];
        int read;
        while ((read = input.read(chunk)) >= 0) {
            buffer.write(chunk, 0, read);
        }
        return buffer.toByteArray();
    }

    /**
     * Verifies that an externally configured SeaTunnel home is forwarded without being overwritten
     * by the script fallback.
     */
    @Test
    public void testClusterScriptPassesCustomSeatunnelHomeToServerJvm() throws Exception {
        Path appDirectory = createMinimalDistribution();
        Path customSeaTunnelHome = temporaryDirectory.resolve("custom-seatunnel-home");
        Files.createDirectories(customSeaTunnelHome);
        List<String> arguments = runClusterScript(appDirectory, customSeaTunnelHome);

        Assertions.assertTrue(
                arguments.contains("-Dseatunnel.home=" + customSeaTunnelHome),
                "seatunnel.home should use the externally configured SeaTunnel home");
        Assertions.assertTrue(
                arguments.contains("-DSEATUNNEL_HOME=" + customSeaTunnelHome),
                "SEATUNNEL_HOME should use the externally configured SeaTunnel home");
    }

    /**
     * Verifies that the foreground start replaces the shell with the JVM, so a SIGTERM sent to the
     * started process reaches the JVM instead of a shell that ignores it.
     */
    @Test
    public void testClusterScriptExecsServerJvmInForeground() throws Exception {
        Path appDirectory = createMinimalDistribution();
        runClusterScript(appDirectory, null);

        List<String> javaParentPid =
                Files.readAllLines(
                        temporaryDirectory.resolve("java-args.txt.ppid"), StandardCharsets.UTF_8);
        Assertions.assertEquals(
                String.valueOf(ProcessHandle.current().pid()),
                javaParentPid.get(0).trim(),
                "The JVM should replace the script process (exec), not run as its child");
    }

    /**
     * Verifies that the Windows cluster script keeps custom SeaTunnel home values and forwards the
     * effective value before later JVM option appends.
     */
    @Test
    public void testWindowsClusterScriptPassesSeatunnelHomeToServerJvm() throws Exception {
        String script =
                new String(Files.readAllBytes(locateWindowsClusterScript()), StandardCharsets.UTF_8)
                        .replace("\r\n", "\n");

        int fallbackIndex = script.indexOf("if not defined SEATUNNEL_HOME");
        int fallbackValueIndex = script.indexOf("set \"SEATUNNEL_HOME=%APP_DIR%\"");
        int seaTunnelHomeJvmOptionIndex =
                script.indexOf(
                        "set \"JAVA_OPTS=!JAVA_OPTS! -Dseatunnel.home=!SEATUNNEL_HOME! "
                                + "-DSEATUNNEL_HOME=!SEATUNNEL_HOME!\"");
        int log4jJvmOptionIndex =
                script.indexOf(
                        "set \"JAVA_OPTS=!JAVA_OPTS! "
                                + "-Dlog4j2.contextSelector=org.apache.logging.log4j.core.async.AsyncLoggerContextSelector\"");

        Assertions.assertTrue(
                fallbackIndex >= 0,
                "Windows cluster script should only fallback when SEATUNNEL_HOME is undefined");
        Assertions.assertTrue(
                fallbackValueIndex > fallbackIndex,
                "Windows cluster script should fallback to APP_DIR as the distribution home");
        Assertions.assertTrue(
                seaTunnelHomeJvmOptionIndex > fallbackValueIndex,
                "Windows cluster script should pass the effective SeaTunnel home to the JVM");
        Assertions.assertTrue(
                seaTunnelHomeJvmOptionIndex < log4jJvmOptionIndex,
                "SeaTunnel home JVM options should be appended before later JVM options");
    }

    @Test
    public void testClusterScriptSkipsHazelcastConfigOnQuorumBackend() throws Exception {
        Path appDirectory = createMinimalDistribution();
        Files.write(
                appDirectory.resolve("config/seatunnel.yaml"),
                ("seatunnel:\n" + "  engine:\n" + "    cluster:\n" + "      backend: raft\n")
                        .getBytes(StandardCharsets.UTF_8));

        List<String> arguments = runClusterScript(appDirectory, null);

        Assertions.assertFalse(
                arguments.stream().anyMatch(a -> a.startsWith("-Dhazelcast.config=")),
                "The quorum control plane reads seatunnel.yaml only");
    }

    @Test
    public void testClusterScriptPassesHazelcastConfigOnHazelcastBackend() throws Exception {
        Path appDirectory = createMinimalDistribution();
        Files.write(
                appDirectory.resolve("config/seatunnel.yaml"),
                ("seatunnel:\n" + "  engine:\n" + "    cluster:\n" + "      backend: hazelcast\n")
                        .getBytes(StandardCharsets.UTF_8));

        List<String> arguments = runClusterScript(appDirectory, null);

        Assertions.assertTrue(
                arguments.contains(
                        "-Dhazelcast.config=" + appDirectory.resolve("config/hazelcast.yaml")),
                "The Hazelcast control plane still reads its member configuration");
    }

    private List<String> runClusterScript(Path appDirectory, Path seaTunnelHome) throws Exception {
        Path capturedArguments = temporaryDirectory.resolve("java-args.txt");
        Path fakeJavaDirectory = createFakeJava(capturedArguments);
        ProcessBuilder processBuilder =
                new ProcessBuilder(
                        "/bin/bash",
                        appDirectory.resolve("bin").resolve("seatunnel-cluster.sh").toString());
        processBuilder.directory(temporaryDirectory.resolve("working-dir").toFile());
        Map<String, String> environment = processBuilder.environment();
        environment.put(
                "PATH",
                fakeJavaDirectory
                        + System.getProperty("path.separator")
                        + environment.getOrDefault("PATH", ""));
        environment.put("CAPTURE_FILE", capturedArguments.toString());
        if (seaTunnelHome == null) {
            environment.remove("SEATUNNEL_HOME");
        } else {
            environment.put("SEATUNNEL_HOME", seaTunnelHome.toString());
        }
        environment.remove("JAVA_OPTS");
        environment.remove("JvmOption");
        environment.remove("SEATUNNEL_CONFIG");
        environment.remove("HAZELCAST_CONFIG");

        Process process = processBuilder.start();
        int exitCode = process.waitFor();

        Assertions.assertEquals(0, exitCode);
        return Files.readAllLines(capturedArguments, StandardCharsets.UTF_8);
    }

    private Path createMinimalDistribution() throws Exception {
        Path appDirectory = temporaryDirectory.resolve("apache-seatunnel");
        Path binDirectory = appDirectory.resolve("bin");
        Path configDirectory = appDirectory.resolve("config");
        Files.createDirectories(binDirectory);
        Files.createDirectories(configDirectory);
        Files.createDirectories(appDirectory.resolve("starter"));
        Files.createDirectories(appDirectory.resolve("lib"));
        Files.createDirectories(temporaryDirectory.resolve("working-dir"));

        Files.copy(locateClusterScript(), binDirectory.resolve("seatunnel-cluster.sh"));
        Files.createFile(configDirectory.resolve("hazelcast.yaml"));
        Files.createFile(configDirectory.resolve("seatunnel.yaml"));
        Files.createFile(configDirectory.resolve("jvm_options"));
        Files.createFile(configDirectory.resolve("jvm_master_options"));
        Files.createFile(configDirectory.resolve("jvm_worker_options"));
        Files.createFile(appDirectory.resolve("starter").resolve("seatunnel-starter.jar"));
        return appDirectory;
    }

    private Path locateScript(String name) {
        Path modulePath = Paths.get("src/main/bin").resolve(name);
        if (Files.exists(modulePath)) {
            return modulePath;
        }
        return Paths.get("seatunnel-core/seatunnel-starter/src/main/bin").resolve(name);
    }

    private Path locateClusterScript() {
        return locateScript("seatunnel-cluster.sh");
    }

    private Path locateWindowsClusterScript() {
        Path modulePath = Paths.get("src/main/bin/seatunnel-cluster.cmd");
        if (Files.exists(modulePath)) {
            return modulePath;
        }
        return Paths.get("seatunnel-core/seatunnel-starter/src/main/bin/seatunnel-cluster.cmd");
    }

    private Path createFakeJava(Path capturedArguments) throws Exception {
        Path fakeJavaDirectory = temporaryDirectory.resolve("fake-java-bin");
        Files.createDirectories(fakeJavaDirectory);
        Path fakeJava = fakeJavaDirectory.resolve("java");
        Files.write(
                fakeJava,
                ("#!/bin/sh\n"
                                + "echo \"$PPID\" > \"$CAPTURE_FILE.ppid\"\n"
                                + "for arg in \"$@\"; do\n"
                                + "  printf '%s\\n' \"$arg\"\n"
                                + "done > \"$CAPTURE_FILE\"\n")
                        .getBytes(StandardCharsets.UTF_8));
        Assertions.assertTrue(fakeJava.toFile().setExecutable(true));
        return fakeJavaDirectory;
    }
}
