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

package org.apache.seatunnel.e2e.connector.kafka;

import org.apache.seatunnel.shade.com.fasterxml.jackson.databind.JsonNode;
import org.apache.seatunnel.shade.com.fasterxml.jackson.databind.ObjectMapper;

import org.apache.seatunnel.api.table.factory.Factory;
import org.apache.seatunnel.e2e.common.container.seatunnel.SeaTunnelContainer;
import org.apache.seatunnel.e2e.common.util.ContainerUtil;
import org.apache.seatunnel.e2e.common.util.JobIdGenerator;
import org.apache.seatunnel.e2e.common.util.MavenJarUtil;
import org.apache.seatunnel.e2e.connector.kafka.recovery.KafkaCanalRecoverySource;
import org.apache.seatunnel.e2e.source.checkpointable.CheckpointableSequenceSource;
import org.apache.seatunnel.e2e.source.checkpointable.CheckpointableSequenceSourceFactory;
import org.apache.seatunnel.e2e.source.checkpointable.CheckpointableSequenceSourceReader;
import org.apache.seatunnel.e2e.source.checkpointable.CheckpointableSequenceSplit;
import org.apache.seatunnel.e2e.source.checkpointable.CheckpointableSequenceSplitEnumerator;
import org.apache.seatunnel.e2e.source.checkpointable.CheckpointableSequenceState;

import org.apache.kafka.clients.admin.AdminClient;
import org.apache.kafka.clients.admin.NewTopic;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.serialization.ByteArrayDeserializer;

import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.condition.DisabledOnOs;
import org.junit.jupiter.api.condition.OS;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.testcontainers.containers.Container;
import org.testcontainers.containers.GenericContainer;
import org.testcontainers.containers.KafkaContainer;
import org.testcontainers.containers.Network;
import org.testcontainers.containers.wait.strategy.Wait;
import org.testcontainers.utility.DockerImageName;
import org.testcontainers.utility.MountableFile;

import java.io.File;
import java.io.IOException;
import java.io.InputStream;
import java.net.HttpURLConnection;
import java.net.URL;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.Comparator;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Properties;
import java.util.Set;
import java.util.concurrent.TimeUnit;
import java.util.jar.JarEntry;
import java.util.jar.JarOutputStream;
import java.util.stream.Collectors;
import java.util.stream.Stream;

import static org.awaitility.Awaitility.await;

/** Real engine checkpoints and broker transactions around a deliberately split changelog pair. */
@DisabledOnOs(OS.WINDOWS)
public class KafkaCanalRecoveryIT {
    private static final String RESOURCES = "/kafka-canal-recovery/";
    private static final ObjectMapper JSON = new ObjectMapper();
    private static final String TOPIC = "canal-recovery";

    @ParameterizedTest
    @CsvSource({"NON,1", "AT_LEAST_ONCE,2", "EXACTLY_ONCE,2"})
    @Timeout(value = 6, unit = TimeUnit.MINUTES)
    void checkpointBetweenImagesSurvivesServerCrash(String semantics, int parallelism)
            throws Exception {
        // Use the project mount so the driver and a sibling Docker container see the same files.
        Path directory =
                Files.createDirectories(Paths.get(ContainerUtil.PROJECT_ROOT_PATH, "target"));
        Path root = Files.createTempDirectory(directory, "kafka-canal-recovery-").toRealPath();
        try (RecoveryContainer runtime = new RecoveryContainer(root, semantics, parallelism)) {
            runtime.startUp();
            String initialJob = Long.toString(JobIdGenerator.newJobId());
            runtime.submit(initialJob, null);
            runtime.awaitStatus(initialJob, "RUNNING");
            await().atMost(90, TimeUnit.SECONDS)
                    .untilAsserted(
                            () -> {
                                for (int i = 0; i < parallelism; i++) {
                                    Assertions.assertTrue(
                                            Files.isRegularFile(root.resolve("completed-" + i)),
                                            "Every reader must complete a checkpoint after its BEFORE");
                                    Assertions.assertEquals(
                                            "0",
                                            Files.readString(
                                                    root.resolve(
                                                            KafkaCanalRecoverySource.FIRST_OFFSET
                                                                    + "-"
                                                                    + i)));
                                }
                            });
            Assertions.assertTrue(
                    runtime.readRecords().isEmpty(), "BEFORE must not be sent separately");
            String oldPid = runtime.killServerJvm();
            for (int i = 0; i < parallelism; i++) {
                Files.delete(root.resolve(KafkaCanalRecoverySource.FIRST_OFFSET + "-" + i));
            }
            runtime.startServerJvm();
            Assertions.assertNotEquals(oldPid, runtime.serverPid());
            Assertions.assertTrue(
                    runtime.readJson(5801, "/hazelcast/rest/maps/running-jobs").isEmpty());
            String restoredJob = Long.toString(JobIdGenerator.newJobId());
            runtime.submit(restoredJob, initialJob);
            runtime.awaitStatus(restoredJob, "RUNNING");
            await().atMost(60, TimeUnit.SECONDS)
                    .untilAsserted(
                            () -> {
                                for (int i = 0; i < parallelism; i++) {
                                    Path cursor =
                                            root.resolve(
                                                    KafkaCanalRecoverySource.FIRST_OFFSET
                                                            + "-"
                                                            + i);
                                    Assertions.assertTrue(Files.isRegularFile(cursor));
                                    Assertions.assertEquals(
                                            "1",
                                            Files.readString(cursor),
                                            "Restore must resume AFTER, not replay BEFORE");
                                }
                            });
            Files.createFile(root.resolve(KafkaCanalRecoverySource.RESTORE_GATE));
            await().atMost(90, TimeUnit.SECONDS)
                    .untilAsserted(() -> assertUpdates(runtime.readRecords(), parallelism));
            Files.createFile(root.resolve(KafkaCanalRecoverySource.FINISH_GATE));
            runtime.awaitStatus(restoredJob, "FINISHED");
            assertUpdates(runtime.readRecords(), parallelism);
        }
    }

    private static void assertUpdates(List<ConsumerRecord<byte[], byte[]>> records, int parallelism)
            throws IOException {
        Assertions.assertEquals(
                parallelism,
                records.size(),
                "Exactly one UPDATE per writer, no loss/duplicate/DELETE/INSERT");
        Set<Long> ids = new HashSet<>();
        for (ConsumerRecord<byte[], byte[]> record : records) {
            Assertions.assertNotNull(record.key());
            Assertions.assertNotNull(record.value());
            JsonNode event = JSON.readTree(record.value());
            Assertions.assertEquals("UPDATE", event.path("type").asText());
            Assertions.assertEquals(1, event.path("old").size());
            Assertions.assertEquals(1, event.path("data").size());
            long id = event.path("data").get(0).path("id").asLong();
            Assertions.assertTrue(ids.add(id), "Duplicate update key");
            Assertions.assertTrue(id >= 0 && id < parallelism);
            Assertions.assertEquals(id, event.path("old").get(0).path("id").asLong());
            Assertions.assertEquals("before-" + id, event.path("old").get(0).path("name").asText());
            Assertions.assertEquals("after-" + id, event.path("data").get(0).path("name").asText());
        }
    }
    /**
     * Owns only a fresh test directory and network; never calls the destructive shared lifecycle.
     */
    private static final class RecoveryContainer extends SeaTunnelContainer
            implements AutoCloseable {

        private static final String SERVER_CLASS =
                "org.apache.seatunnel.core.starter.seatunnel.SeaTunnelServer";
        private final Path root;
        private final String semantics;
        private final int parallelism;
        private KafkaContainer broker;
        private final Network network = Network.newNetwork();

        private RecoveryContainer(Path root, String semantics, int parallelism) {
            this.root = root;
            this.semantics = semantics;
            this.parallelism = parallelism;
        }

        @Override
        public void startUp() throws Exception {
            broker =
                    new KafkaContainer(DockerImageName.parse("confluentinc/cp-kafka:7.0.9"))
                            .withNetwork(network)
                            .withNetworkAliases("kafka");
            broker.start();
            try (AdminClient admin =
                    AdminClient.create(
                            Collections.singletonMap(
                                    "bootstrap.servers", broker.getBootstrapServers()))) {
                admin.createTopics(Collections.singleton(new NewTopic(TOPIC, 2, (short) 1)))
                        .all()
                        .get(30, TimeUnit.SECONDS);
            }
            Path config = writeResource("job.conf", "kafka-canal-recovery.conf");
            Path yaml = writeResource("seatunnel.yaml", "kafka-canal-recovery-seatunnel.yaml");
            Path sourceJar = createSourceJar();
            Path mapping = root.resolve("kafka-canal-recovery-plugin-mapping.properties");
            String base =
                    Files.readString(
                            Paths.get(
                                    ContainerUtil.PROJECT_ROOT_PATH, "plugin-mapping.properties"));
            Files.writeString(
                    mapping,
                    base
                            + "\nseatunnel.source."
                            + KafkaCanalRecoverySource.NAME
                            + " = kafka-canal-recovery-source\n");
            Files.createDirectories(root.resolve("checkpoints"));

            // PID 1 stays alive when only SeaTunnelServer receives SIGKILL; mounts and files
            // survive.
            server =
                    new GenericContainer<>(getDockerImage())
                            .withNetwork(network)
                            .withNetworkAliases("server")
                            .withEnv("TZ", "UTC")
                            .withCommand("sh", "-c", "while :; do sleep 1; done")
                            .withExposedPorts(5801, 8080)
                            .withFileSystemBind(root.toString(), root.toString())
                            .waitingFor(
                                    Wait.forSuccessfulCommand(
                                            "test -f /tmp/seatunnel/bin/seatunnel-cluster.sh"));
            copySeaTunnelStarterToContainer(server);
            server.withCopyFileToContainer(
                    MountableFile.forHostPath(
                            ContainerUtil.PROJECT_ROOT_PATH
                                    + "/seatunnel-e2e/seatunnel-engine-e2e/connector-seatunnel-e2e-base/src/test/resources/"),
                    SEATUNNEL_HOME + "/config");
            server.withCopyFileToContainer(
                    MountableFile.forHostPath(yaml), SEATUNNEL_HOME + "/config/seatunnel.yaml");
            server.withCopyFileToContainer(
                    MountableFile.forHostPath(config),
                    SEATUNNEL_HOME + "/kafka-canal-recovery.conf");
            server.withCopyFileToContainer(
                    MountableFile.forHostPath(sourceJar),
                    SEATUNNEL_HOME + "/connectors/kafka-canal-recovery-source.jar");
            server.withCopyFileToContainer(
                    MountableFile.forHostPath(mapping),
                    SEATUNNEL_HOME + "/connectors/plugin-mapping.properties");
            server.withCopyFileToContainer(
                    MountableFile.forHostPath(MavenJarUtil.getHadoop3UberJarPath()),
                    CONTAINER_HADOOP_JAR_PATH.toString());
            List<File> jars =
                    ContainerUtil.getConnectorFiles(
                            new File(ContainerUtil.PROJECT_ROOT_PATH, "seatunnel-connectors-v2"),
                            Collections.singleton("connector-kafka"),
                            "connector-");
            Assertions.assertEquals(
                    1, jars.size(), "Exactly one built Kafka connector is required");
            server.withCopyFileToContainer(
                    MountableFile.forHostPath(jars.get(0).toPath()),
                    SEATUNNEL_HOME + "/connectors/" + jars.get(0).getName());
            applyJavaToolOptions(server);
            server.start();
            startServerJvm();
        }

        private Path writeResource(String resource, String name) throws IOException {
            Path target = root.resolve(name);
            try (InputStream in =
                    KafkaCanalRecoveryIT.class.getResourceAsStream(RESOURCES + resource)) {
                Assertions.assertNotNull(in, resource);
                String text =
                        new String(in.readAllBytes(), StandardCharsets.UTF_8)
                                .replace("@ROOT@", root.toString())
                                .replace("@SEMANTICS@", semantics)
                                .replace("@PARALLELISM@", Integer.toString(parallelism));
                Files.writeString(target, text);
            }
            return target;
        }

        private void startServerJvm() throws Exception {
            Assertions.assertTrue(
                    serverPids().isEmpty(), "Never start two server JVMs on this warehouse");
            check(
                    server.execInContainer(
                            "bash", SEATUNNEL_HOME + "/bin/seatunnel-cluster.sh", "-d"));
            await().atMost(90, TimeUnit.SECONDS)
                    .ignoreException(IOException.class)
                    .untilAsserted(
                            () -> {
                                Assertions.assertEquals(1, serverPids().size());
                                check(
                                        server.execInContainer(
                                                "grep",
                                                "-q",
                                                "received new worker register:",
                                                SEATUNNEL_HOME + "/logs/seatunnel-server.out"));
                                Assertions.assertNotNull(
                                        readJson(5801, "/hazelcast/rest/maps/running-jobs"));
                            });
        }

        private String killServerJvm() throws Exception {
            String pid = serverPid();
            check(server.execInContainer("kill", "-9", pid));
            await().atMost(30, TimeUnit.SECONDS)
                    .untilAsserted(
                            () ->
                                    Assertions.assertTrue(
                                            serverPids().isEmpty(),
                                            "Old JVM must be gone before restart"));
            Assertions.assertTrue(
                    server.isRunning(), "Crash must preserve the container and mounted storage");
            return pid;
        }

        private List<String> serverPids() throws Exception {
            Container.ExecResult result = server.execInContainer("jps", "-l");
            check(result);
            return Arrays.stream(result.getStdout().split("\n"))
                    .map(String::trim)
                    .filter(line -> line.endsWith(" " + SERVER_CLASS))
                    .map(line -> line.split("\\s+")[0])
                    .collect(Collectors.toList());
        }

        private String serverPid() throws Exception {
            List<String> pids = serverPids();
            Assertions.assertEquals(1, pids.size(), "Exactly one dedicated server JVM is required");
            Assertions.assertTrue(pids.get(0).matches("[0-9]+"));
            return pids.get(0);
        }

        private void submit(String jobId, String restoreSource) throws Exception {
            List<String> command =
                    new ArrayList<>(
                            Arrays.asList(
                                    "timeout",
                                    "90",
                                    "bash",
                                    SEATUNNEL_HOME + "/bin/seatunnel.sh",
                                    "--config",
                                    SEATUNNEL_HOME + "/kafka-canal-recovery.conf",
                                    "--set-job-id",
                                    jobId,
                                    "--async"));
            if (restoreSource != null) {
                command.add("--restore-with-checkpoint");
                command.add(restoreSource);
            }
            check(server.execInContainer(command.toArray(new String[0])));
        }

        private void awaitStatus(String jobId, String expected) {
            await().atMost(90, TimeUnit.SECONDS)
                    .ignoreException(IOException.class)
                    .untilAsserted(
                            () -> {
                                String actual = status(jobId);
                                if ("FAILED".equals(actual) || "CANCELED".equals(actual)) {
                                    throw new IllegalStateException(
                                            "Recovery job unexpectedly ended " + actual);
                                }
                                Assertions.assertEquals(expected, actual);
                            });
        }

        private String status(String jobId) throws IOException {
            return readJson(8080, "/job-info/" + jobId).path("jobStatus").asText();
        }

        private List<ConsumerRecord<byte[], byte[]>> readRecords() {
            Properties properties = new Properties();
            properties.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, broker.getBootstrapServers());
            properties.put(
                    ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG,
                    ByteArrayDeserializer.class.getName());
            properties.put(
                    ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG,
                    ByteArrayDeserializer.class.getName());
            properties.put(ConsumerConfig.ISOLATION_LEVEL_CONFIG, "read_committed");
            List<ConsumerRecord<byte[], byte[]>> records = new ArrayList<>();
            try (KafkaConsumer<byte[], byte[]> consumer = new KafkaConsumer<>(properties)) {
                List<TopicPartition> partitions =
                        Arrays.asList(new TopicPartition(TOPIC, 0), new TopicPartition(TOPIC, 1));
                consumer.assign(partitions);
                consumer.seekToBeginning(partitions);
                Map<TopicPartition, Long> ends = consumer.endOffsets(partitions);
                long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(10);
                while (partitions.stream().anyMatch(p -> consumer.position(p) < ends.get(p))) {
                    if (System.nanoTime() > deadline) {
                        throw new IllegalStateException(
                                "Timed out consuming committed Kafka records");
                    }
                    consumer.poll(Duration.ofMillis(100)).forEach(records::add);
                }
            }
            return records;
        }

        private JsonNode readJson(int port, String path) throws IOException {
            HttpURLConnection connection =
                    (HttpURLConnection)
                            new URL("http", server.getHost(), server.getMappedPort(port), path)
                                    .openConnection();
            connection.setConnectTimeout(2000);
            connection.setReadTimeout(2000);
            try {
                if (connection.getResponseCode() != 200) {
                    throw new IOException(
                            "Unexpected REST response "
                                    + connection.getResponseCode()
                                    + " for "
                                    + path);
                }
                try (InputStream in = connection.getInputStream()) {
                    return JSON.readTree(in);
                }
            } finally {
                connection.disconnect();
            }
        }

        private Path createSourceJar() throws IOException {
            Path jar = root.resolve("kafka-canal-recovery-source.jar");
            try (JarOutputStream out = new JarOutputStream(Files.newOutputStream(jar))) {
                for (Class<?> type :
                        Arrays.asList(
                                KafkaCanalRecoverySource.class,
                                CheckpointableSequenceSource.class,
                                CheckpointableSequenceSourceFactory.class,
                                CheckpointableSequenceSourceReader.class,
                                CheckpointableSequenceSplit.class,
                                CheckpointableSequenceSplitEnumerator.class,
                                CheckpointableSequenceState.class)) {
                    addClass(out, type);
                }
                out.putNextEntry(new JarEntry("META-INF/services/" + Factory.class.getName()));
                out.write(
                        (KafkaCanalRecoverySource.RecoveryFactory.class.getName() + "\n")
                                .getBytes(StandardCharsets.UTF_8));
                out.closeEntry();
            }
            return jar;
        }

        private void addClass(JarOutputStream out, Class<?> type) throws IOException {
            String name = type.getName().replace('.', '/') + ".class";
            out.putNextEntry(new JarEntry(name));
            try (InputStream in = type.getClassLoader().getResourceAsStream(name)) {
                if (in == null) {
                    throw new IOException("Missing compiled test fixture " + name);
                }
                in.transferTo(out);
            }
            out.closeEntry();
            for (Class<?> nested : type.getDeclaredClasses()) {
                addClass(out, nested);
            }
        }

        private static void check(Container.ExecResult result) {
            Assertions.assertEquals(
                    0, result.getExitCode(), result.getStdout() + result.getStderr());
        }

        @Override
        public void close() throws Exception {
            try {
                if (server != null && server.isRunning()) {
                    if (!serverPids().isEmpty()) {
                        killServerJvm();
                    }
                    // Only this freshly created directory is removed, never the shared E2E mount.
                    check(
                            server.execInContainer(
                                    "find", root.toString(), "-mindepth", "1", "-delete"));
                }
            } finally {
                try {
                    if (server != null) {
                        server.stop();
                    }
                } finally {
                    if (broker != null) {
                        broker.stop();
                    }
                    network.close();
                    try (Stream<Path> paths = Files.walk(root)) {
                        for (Path path :
                                paths.sorted(Comparator.reverseOrder())
                                        .collect(Collectors.toList())) {
                            Files.deleteIfExists(path);
                        }
                    }
                }
            }
        }
    }
}
