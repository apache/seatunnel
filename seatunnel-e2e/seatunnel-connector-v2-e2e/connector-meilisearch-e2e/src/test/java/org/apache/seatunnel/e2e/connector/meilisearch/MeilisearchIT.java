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

package org.apache.seatunnel.e2e.connector.meilisearch;

import org.apache.seatunnel.shade.com.fasterxml.jackson.databind.JsonNode;
import org.apache.seatunnel.shade.com.fasterxml.jackson.databind.ObjectMapper;

import org.apache.seatunnel.api.table.factory.Factory;
import org.apache.seatunnel.connectors.seatunnel.fake.source.FakeSource;
import org.apache.seatunnel.e2e.common.TestResource;
import org.apache.seatunnel.e2e.common.TestSuiteBase;
import org.apache.seatunnel.e2e.common.container.AbstractTestContainer;
import org.apache.seatunnel.e2e.common.container.EngineType;
import org.apache.seatunnel.e2e.common.container.TestContainer;
import org.apache.seatunnel.e2e.common.junit.DisabledOnContainer;
import org.apache.seatunnel.e2e.common.util.ContainerUtil;
import org.apache.seatunnel.e2e.common.util.DependencyJar;

import org.awaitility.Awaitility;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.TestTemplate;
import org.junit.jupiter.api.io.TempDir;
import org.testcontainers.containers.Container;
import org.testcontainers.containers.GenericContainer;
import org.testcontainers.containers.wait.strategy.Wait;
import org.testcontainers.utility.MountableFile;

import java.io.InputStream;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.file.FileSystem;
import java.nio.file.FileSystems;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;
import java.time.Duration;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashSet;
import java.util.List;
import java.util.Set;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

@DisabledOnContainer(
        value = {},
        type = {EngineType.SPARK, EngineType.FLINK})
class MeilisearchIT extends TestSuiteBase implements TestResource {
    private static final String KEY = "meili-e2e-fixture-key-13884";
    private static final String RESPONSE_MARKER = "meili-response-only-marker";
    private static final int MEILI_PORT = 7700;
    private static final int RELAY_PORT = 7701;
    private final ObjectMapper json = new ObjectMapper();
    private final HttpClient client = HttpClient.newHttpClient();
    private GenericContainer<?> meili;
    private GenericContainer<?> relay;

    @TempDir Path tempDir;

    @BeforeAll
    @Override
    public void startUp() {
        meili =
                new GenericContainer<>("getmeili/meilisearch:v1.59.0")
                        .withNetwork(NETWORK)
                        .withNetworkAliases("meili")
                        .withExposedPorts(MEILI_PORT)
                        .withEnv("MEILI_MASTER_KEY", KEY)
                        .withEnv("MEILI_NO_ANALYTICS", "true")
                        .waitingFor(Wait.forHttp("/health"));
        meili.start();
        relay =
                new GenericContainer<>("python:3.12-alpine")
                        .withNetwork(NETWORK)
                        .withNetworkAliases("meili-relay")
                        .withExposedPorts(RELAY_PORT)
                        .withCopyFileToContainer(
                                MountableFile.forClasspathResource("meilisearch/relay.py"),
                                "/relay.py")
                        .withCommand("python", "/relay.py")
                        .waitingFor(Wait.forHttp("/health"));
        relay.start();
    }

    @AfterAll
    @Override
    public void tearDown() {
        if (relay != null) {
            relay.stop();
        }
        if (meili != null) {
            meili.stop();
        }
    }

    @TestTemplate
    void confirmsIndexedDocument(TestContainer engine) throws Exception {
        createIndex("valid");
        Container.ExecResult result =
                engine.executeJob(
                        "/meilisearch/batch.conf", Arrays.asList("index=valid", "document_id=sku"));
        assertEquals(0, result.getExitCode());
        assertEquals(1, documents("valid").size());
        assertEquals("sku", documents("valid").get(0).get("id").asText());
        assertEquals("succeeded", tasks("valid").get(0).get("status").asText());
        assertRedacted(output(engine, result));
    }

    @TestTemplate
    void rejectsFailedIndexingTaskWithoutLoggingItsBody(TestContainer engine) throws Exception {
        createIndex("invalid");
        Container.ExecResult result =
                engine.executeJob(
                        "/meilisearch/batch.conf",
                        Arrays.asList("index=invalid", "document_id=bad.id"));
        assertEquals(1, result.getExitCode());
        JsonNode tasks = tasks("invalid");
        assertEquals(1, tasks.size());
        JsonNode task = tasks.get(0);
        assertEquals("invalid_document_id", task.at("/error/code").asText());
        assertTrue(documents("invalid").isEmpty());
        assertTrue(observation("invalid").path("marked").asBoolean());
        String logs = output(engine, result);
        assertTrue(logs.contains("task " + task.get("uid") + " failed: invalid_document_id"));
        assertRedacted(logs);
    }

    @TestTemplate
    void replaysInSourceOrder(TestContainer engine) throws Exception {
        checkRecovery(engine, "ordered");
    }

    @TestTemplate
    void replayOverwritesAnIndependentWrite(TestContainer engine) throws Exception {
        checkRecovery(engine, "competing");
    }

    @TestTemplate
    void recoversWhenTheSubmissionReplyIsLost(TestContainer engine) throws Exception {
        checkRecovery(engine, "lost");
    }

    private void checkRecovery(TestContainer engine, String index) throws Exception {
        createIndex(index);
        String previousLogs = engine.getServerLogs();
        Container.ExecResult result = runReplay(engine, index);
        assertEquals(0, result.getExitCode());
        String serverLogs = engine.getServerLogs();
        String logs =
                (serverLogs.startsWith(previousLogs)
                                ? serverLogs.substring(previousLogs.length())
                                : serverLogs)
                        + result.getStdout()
                        + result.getStderr();
        JsonNode observed = observation(index);
        JsonNode posts = observed.get("posts");
        assertEquals(6, posts.size()); // two splits, only the second replayed
        Set<Long> uids = new HashSet<>();
        for (int i = 0; i < posts.size(); i++) {
            assertEquals(1 + i % 2, posts.get(i).get(1).asInt());
            assertTrue(uids.add(posts.get(i).get(0).asLong()));
        }
        assertEquals(posts.get(3).get(0), observed.get("fault"));
        JsonNode readbacks = observed.get("seen");
        assertEquals(posts.get(4), readbacks.get(readbacks.size() - 2));
        assertEquals(posts.get(5), readbacks.get(readbacks.size() - 1));
        JsonNode realTasks = tasks(index);
        assertEquals("competing".equals(index) ? 7 : 6, realTasks.size());
        for (JsonNode task : realTasks) {
            assertEquals("succeeded", task.get("status").asText());
            uids.remove(task.get("uid").asLong());
        }
        assertTrue(uids.isEmpty());
        assertEquals(1, documents(index).size());
        assertEquals(2, documents(index).get(0).get("rev").asInt());
        if ("competing".equals(index)) {
            assertEquals(9, observed.get("independent").asInt());
        }
        assertTrue(logs.contains("then restore the pipeline"));
        assertTrue(logs.contains("pending checkpoint notify finished"));
        assertTrue(
                logs.contains(
                        "lost".equals(index)
                                ? "Timed out submitting Meilisearch batch (delivery unknown)"
                                : "Timed out waiting for Meilisearch task "
                                        + observed.get("fault")));
        assertRedacted(logs);
    }

    private Container.ExecResult runReplay(TestContainer engine, String index) throws Exception {
        // Keep the checkpoint gate in the fixture, using the same generator and split state
        // as FakeSource. Register it only for this job and restore the shared engine's mapping.
        Path jobDir = Files.createDirectory(tempDir.resolve(index));
        Path jar = jobDir.resolve("meili-replay.jar");
        Files.copy(DependencyJar.of(FakeSource.class).path(), jar);
        try (FileSystem fs = FileSystems.newFileSystem(jar, (ClassLoader) null)) {
            for (Class<?> type :
                    List.of(
                            ReplaySource.class,
                            ReplaySource.Factory.class,
                            ReplaySource.Reader.class)) {
                String resource = "/" + type.getName().replace('.', '/') + ".class";
                Path entry = fs.getPath(resource);
                Files.createDirectories(entry.getParent());
                try (InputStream input = type.getResourceAsStream(resource)) {
                    Files.copy(input, entry);
                }
            }
            Files.writeString(
                    fs.getPath("/META-INF/services/" + Factory.class.getName()),
                    ReplaySource.Factory.class.getName() + "\n");
        }
        String connectors = AbstractTestContainer.SEATUNNEL_HOME + "connectors/";
        engine.copyAbsolutePathToContainer(jar.toString(), connectors + jar.getFileName());
        Path original = Path.of(ContainerUtil.PROJECT_ROOT_PATH, ContainerUtil.PLUGIN_MAPPING_FILE);
        Path mapping = jobDir.resolve(ContainerUtil.PLUGIN_MAPPING_FILE);
        Files.copy(original, mapping);
        Files.writeString(
                mapping,
                "\nseatunnel.source.MeiliReplay = meili-replay\n",
                StandardOpenOption.APPEND);
        String target = connectors + ContainerUtil.PLUGIN_MAPPING_FILE;
        try {
            engine.copyAbsolutePathToContainer(mapping.toString(), target);
            return engine.executeJob(
                    "/meilisearch/replay.conf", Collections.singletonList("index=" + index));
        } finally {
            engine.copyAbsolutePathToContainer(original.toString(), target);
        }
    }

    private String output(TestContainer engine, Container.ExecResult result) {
        return result.getStdout() + result.getStderr() + engine.getServerLogs();
    }

    private void assertRedacted(String logs) {
        assertFalse(logs.contains(KEY), "Meilisearch credential found in SeaTunnel output");
        assertFalse(logs.contains(RESPONSE_MARKER), "Raw response found in SeaTunnel output");
    }

    private void createIndex(String index) throws Exception {
        String body = json.createObjectNode().put("uid", index).put("primaryKey", "id").toString();
        long uid = request(meili, MEILI_PORT, "/indexes", body).get("taskUid").asLong();
        Awaitility.await()
                .atMost(Duration.ofSeconds(15))
                .until(
                        () ->
                                "succeeded"
                                        .equals(
                                                request(meili, MEILI_PORT, "/tasks/" + uid, null)
                                                        .get("status")
                                                        .asText()));
    }

    private JsonNode documents(String index) throws Exception {
        return request(meili, MEILI_PORT, "/indexes/" + index + "/documents", null).get("results");
    }

    private JsonNode tasks(String index) throws Exception {
        return request(
                        meili,
                        MEILI_PORT,
                        "/tasks?types=documentAdditionOrUpdate&indexUids=" + index,
                        null)
                .get("results");
    }

    private JsonNode observation(String index) throws Exception {
        return request(relay, RELAY_PORT, "/observations/" + index, null);
    }

    private JsonNode request(GenericContainer<?> service, int port, String path, String body)
            throws Exception {
        URI uri =
                new URI(
                                "http",
                                null,
                                service.getHost(),
                                service.getMappedPort(port),
                                null,
                                null,
                                null)
                        .resolve(path);
        HttpRequest.Builder request = HttpRequest.newBuilder(uri).timeout(Duration.ofSeconds(10));
        if (service == meili) {
            request.header("Authorization", "Bearer " + KEY);
        }
        if (body != null) {
            request.header("Content-Type", "application/json")
                    .POST(HttpRequest.BodyPublishers.ofString(body));
        }
        HttpResponse<byte[]> response =
                client.send(request.build(), HttpResponse.BodyHandlers.ofByteArray());
        assertEquals(body == null ? 200 : 202, response.statusCode());
        return json.readTree(response.body());
    }
}
