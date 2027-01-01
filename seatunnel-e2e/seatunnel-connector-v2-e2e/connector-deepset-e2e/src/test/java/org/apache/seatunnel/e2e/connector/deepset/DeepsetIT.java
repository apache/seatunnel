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
package org.apache.seatunnel.e2e.connector.deepset;

import org.apache.seatunnel.shade.com.fasterxml.jackson.annotation.JsonProperty;
import org.apache.seatunnel.shade.com.fasterxml.jackson.core.JsonFactory;
import org.apache.seatunnel.shade.com.fasterxml.jackson.databind.DeserializationFeature;
import org.apache.seatunnel.shade.com.fasterxml.jackson.databind.JsonNode;
import org.apache.seatunnel.shade.com.fasterxml.jackson.databind.ObjectMapper;
import org.apache.seatunnel.shade.com.fasterxml.jackson.databind.node.ArrayNode;
import org.apache.seatunnel.shade.com.fasterxml.jackson.databind.node.JsonNodeFactory;
import org.apache.seatunnel.shade.com.fasterxml.jackson.databind.node.ObjectNode;

import org.apache.seatunnel.connectors.seatunnel.deepset.DeepsetRecoveryProbe;
import org.apache.seatunnel.e2e.common.TestSuiteBase;
import org.apache.seatunnel.e2e.common.container.seatunnel.SeaTunnelContainer;
import org.apache.seatunnel.e2e.common.util.ContainerUtil;

import org.awaitility.Awaitility;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.TestInstance;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.api.parallel.Execution;
import org.junit.jupiter.api.parallel.ExecutionMode;
import org.testcontainers.containers.Container;
import org.testcontainers.containers.GenericContainer;
import org.testcontainers.utility.MountableFile;

import java.io.IOException;
import java.io.InputStream;
import java.net.URI;
import java.net.URISyntaxException;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.net.http.HttpResponse.BodyHandlers;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.nio.file.DirectoryStream;
import java.nio.file.Files;
import java.nio.file.Path;
import java.security.KeyStore;
import java.security.MessageDigest;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Base64;
import java.util.Collections;
import java.util.HashSet;
import java.util.List;
import java.util.Set;
import java.util.TreeSet;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.ThreadLocalRandom;
import java.util.concurrent.TimeUnit;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Verifies native Deepset file writes through Java 11 Zeta.
 *
 * <p>The Java HTTPS peer checks exact workspace lookup, multipart Markdown and native metadata.
 */
@TestInstance(TestInstance.Lifecycle.PER_CLASS)
@Execution(ExecutionMode.SAME_THREAD)
class DeepsetIT extends TestSuiteBase {
    private static final ObjectMapper JSON =
            new ObjectMapper()
                    .enable(DeserializationFeature.USE_BIG_DECIMAL_FOR_FLOATS)
                    .setNodeFactory(JsonNodeFactory.withExactBigDecimals(true));
    private static String trust, wrongTrust, wrongNameTrust;
    @TempDir static Path directory;
    private final ExecutorService tasks = Executors.newCachedThreadPool();
    private Engine engine;
    private Future<Container.ExecResult> peer;
    private String active;

    @BeforeAll
    void startsOnlyOwnedTlsAndEngineServices() throws Exception {
        trust = identity("trusted", DeepsetPeer.HOST, "");
        wrongTrust = identity("untrusted", DeepsetPeer.HOST, "");
        wrongNameTrust = identity("wrong-name", "unrelated.invalid", "");
        engine = new Engine(directory);
        engine.startUp();
        peer = tasks.submit(engine::peer);
        Awaitility.await().atMost(20, TimeUnit.SECONDS).until(() -> engine.exists("ready"));
    }

    @AfterEach
    void rejectsUnexpectedTrafficAndRestoresTheNormalCertificate() throws Exception {
        if (active != null) {
            assertFalse(engine.exists(active + ".invalid"), active);
        }
        selectIdentity("trusted");
    }

    @AfterAll
    void stopsOnlyOwnedServices() throws Exception {
        try {
            if (engine != null) {
                try {
                    if (peer != null) {
                        engine.touch("stop");
                        success(peer.get(20, TimeUnit.SECONDS));
                    }
                } finally {
                    engine.tearDown();
                }
            }
        } finally {
            tasks.shutdownNow();
        }
    }

    private static final String WORKSPACE = "test-workspace";
    private static final String NAMESPACE = "team-documents";
    private static final String WORKSPACE_ID = "b9efb984-2fd0-4c46-b4dc-d3f6738a1629";
    private static final String OTHER_ID = "dfb17af6-ffcb-4a76-adfa-c9de38cfb877";
    private static final String FILE_ID = "09db9a34-133c-4231-bba7-7a39bbed1930";
    private static final String WORKSPACE_PATH = "/api/v1/workspaces/" + WORKSPACE;
    private static final String FILES = WORKSPACE_PATH + "/files";
    private static final String OWNER = "seatunnel_document_id";
    private static final String REVISION = "seatunnel_document_fingerprint";

    @Test
    void uploadsFullMarkdownAndTypedMetadataUsingTheAuthenticatedWorkspace() throws Exception {
        Input row = new Input("folder/a%2Fb?version=1", "# Markdown\r\n数据 café 🌏\n+ ; \"text\"");
        Settings s = new Settings("exact-multipart", row);
        execute(s, List.of(workspace(), upload(s, row, "FAIL")));
    }

    @Test
    void supportsRenamedColumnsAndScopesDocumentIdentityByExplicitNamespace() throws Exception {
        Input row = new Input("share/path", "a sample");
        Settings s = new Settings("renamed-input", row);
        s.namespace = "second-folder";
        s.keyField = "source_document";
        s.contentField = "markdown";
        s.fields.set(s.keyField, s.fields.remove("document_key"));
        s.fields.set(s.contentField, s.fields.remove("content"));
        ObjectNode configured = (ObjectNode) s.input.get(0).path("fields");
        configured.set(s.keyField, configured.remove("document_key"));
        configured.set(s.contentField, configured.remove("content"));
        execute(s, List.of(workspace(), upload(s, row, "FAIL")));
    }

    @Test
    void rejectsAppendNameConflictWithoutASecondUploadOrLookup() throws Exception {
        Input row = new Input("record", "first file");
        Settings s = new Settings("append-conflict", row, row);
        s.mode = "APPEND";
        fails(
                s,
                List.of(
                        workspace(),
                        upload(s, row, "FAIL"),
                        upload(s, row, "FAIL").put("status", 409)),
                "same-name conflict");
    }

    @Test
    void allowsIntentionalSameNameCopiesInTheNativeKeepMode() throws Exception {
        Input row = new Input("record", "repeat file");
        Settings s = new Settings("native-keep", row, row);
        s.mode = "KEEP";
        execute(
                s,
                List.of(
                        workspace(),
                        upload(s, row, "KEEP"),
                        upload(s, row, "KEEP")
                                .put("response", "{\"file_id\":\"" + OTHER_ID + "\"}")));
    }

    @Test
    void acceptsDeduplicatedConflictOnlyAfterVerifyingOneOwnedExactRevision() throws Exception {
        Input row = new Input("record", "immutable body");
        Settings s = new Settings("dedupe-proof", row, row);
        ObjectNode entry = existing(s, row);
        execute(
                s,
                List.of(
                        workspace(),
                        upload(s, row, "FAIL"),
                        upload(s, row, "FAIL").put("status", 409),
                        files(s, row, false, entry)));
    }

    @Test
    void rejectsSameNameWithChangedContentOrMetadataEvenWhenSizeMatches() throws Exception {
        Input original = new Input("record", "one");
        Input modified = new Input("record", "two");
        for (boolean changeData : List.of(true, false)) {
            Settings s =
                    new Settings("dedupe-changed-" + changeData, changeData ? modified : original);
            ObjectNode old = existing(s, original);
            if (!changeData) {
                ((ObjectNode) old.path("meta")).put(REVISION, "1".repeat(64));
            }
            fails(
                    s,
                    List.of(
                            workspace(),
                            upload(s, changeData ? modified : original, "FAIL").put("status", 409),
                            files(s, original, false, old)),
                    "without proof of the same document revision");
        }
    }

    @Test
    void rejectsForeignIncompleteAndDuplicateMatchesBeforeOverwrite() throws Exception {
        Input row = new Input("record", "hello");
        for (String mode :
                List.of("foreign", "duplicate", "more", "wrong-id", "wrong-name", "no-marker")) {
            Settings s = new Settings("overwrite-shared-" + mode, row);
            s.mode = "OVERWRITE";
            ObjectNode entry = existing(s, row);
            if (mode.equals("foreign")) {
                ((ObjectNode) entry.path("meta")).put(OWNER, "f".repeat(64));
            } else if (mode.equals("wrong-id")) {
                entry.put("file_id", "unconfirmed");
            } else if (mode.equals("wrong-name")) {
                entry.put("name", entry.path("name").textValue() + "-other");
            } else if (mode.equals("no-marker")) {
                ((ObjectNode) entry.path("meta")).remove(REVISION);
            }
            String reason =
                    mode.equals("no-marker") ? "lacks a valid revision marker" : "file lookup";
            List<ObjectNode> matches =
                    mode.equals("duplicate") ? List.of(entry, entry.deepCopy()) : List.of(entry);
            fails(
                    s,
                    List.of(
                            workspace(),
                            files(s, row, mode.equals("more"), matches.toArray(new ObjectNode[0]))),
                    reason);
        }
    }

    @Test
    void overwritesOnlyTheExactOwnedDocumentAndSkipsAnUnchangedRevision() throws Exception {
        Input a = new Input("record", "first revision"),
                b = new Input("record", "second revision", "UPDATE_AFTER");
        Settings s = new Settings("overwrite-ordered", a, b, b);
        s.mode = "OVERWRITE";
        execute(
                s,
                List.of(
                        workspace(),
                        files(s, a, false),
                        upload(s, a, "OVERWRITE"),
                        files(s, b, false, existing(s, a)),
                        upload(s, b, "OVERWRITE"),
                        files(s, b, false, existing(s, b))));
    }

    @Test
    void neverRetriesAnAmbiguousOverwriteOrDispatchesTheNewerSameKeyRevision() throws Exception {
        Input a = new Input("record", "first revision"), b = new Input("record", "later revision");
        Settings s = new Settings("overwrite-uncertain", a, b);
        s.mode = "OVERWRITE";
        s.attempts = 5;
        fails(
                s,
                List.of(
                        workspace(),
                        files(s, a, false),
                        upload(s, a, "OVERWRITE").put("status", 503).put("Retry-After", "0")),
                "upload outcome is uncertain");
    }

    @Test
    void boundsAStreamingAcknowledgementWithoutReplayingTheUpload() throws Exception {
        Input a = new Input("record", "first revision"), b = new Input("record", "later revision");
        Settings s = new Settings("upload-receipt-deadline", a, b);
        s.mode = "OVERWRITE";
        s.timeout = 2500;
        fails(
                s,
                List.of(
                        workspace(),
                        files(s, a, false),
                        upload(s, a, "OVERWRITE").put("mode", "trickle")),
                "upload outcome is uncertain");
        Awaitility.await()
                .atMost(8, TimeUnit.SECONDS)
                .until(() -> engine.exists(s.name + ".disconnect"));
    }

    @Test
    void cannotAcknowledgeALateAppliedOverwriteOrSendTheLaterRevision() throws Exception {
        Input a = new Input("record", "delayed revision"),
                b = new Input("record", "newer revision");
        Settings settings = new Settings("late-provider-application", a, b);
        settings.mode = "OVERWRITE";
        settings.timeout = 1600;
        ObjectNode delayed =
                upload(settings, a, "OVERWRITE").put("mode", "late-apply").put("delay", 3800);
        fails(
                settings,
                List.of(workspace(), files(settings, a, false), delayed),
                "upload outcome is uncertain");
        Awaitility.await()
                .atMost(10, TimeUnit.SECONDS)
                .until(() -> engine.exists(settings.name + ".applied"));
        List<String> applications = engine.lines(settings.name + ".applied");
        assertEquals(1, applications.size());
        assertEquals(delayed.path("upload"), JSON.readTree(applications.get(0)));
        consumed(settings.name, 3);
    }

    @Test
    void rejectsMissingReceiptsAndTreatsUnexpectedSuccessCodesAsUncertain() throws Exception {
        Input row = new Input("record", "file body");
        for (int status : List.of(201, 202, 429)) {
            Settings s = new Settings("uncertain-upload-" + status, row, row);
            fails(
                    s,
                    List.of(
                            workspace(),
                            upload(s, row, "FAIL")
                                    .put("status", status)
                                    .put("response", "{\"file_id\":\"invalid\"}")),
                    "upload outcome is uncertain");
        }
    }

    @Test
    void reportsProviderAuthorizationQuotaAndFormatFailuresWithoutLeakingBodies() throws Exception {
        Input row = new Input("record", "file body");
        for (int status : List.of(401, 403, 402, 413, 415, 422)) {
            Settings s = new Settings("explicit-status-" + status, row);
            fails(
                    s,
                    List.of(
                            workspace(),
                            upload(s, row, "FAIL")
                                    .put("status", status)
                                    .put(
                                            "response",
                                            "private-provider-message " + DeepsetPeer.TOKEN)),
                    "HTTP " + status);
        }
    }

    @Test
    void verifiesWorkspaceIdentityAndNeverWritesToAnUnconfirmedWorkspace() throws Exception {
        Input row = new Input("record", "file body");
        fails(
                new Settings("missing-workspace", row),
                List.of(workspace().put("status", 404)),
                "HTTP 404");
        fails(
                new Settings("wrong-workspace-response", row),
                List.of(
                        workspace()
                                .put(
                                        "response",
                                        "{\"name\":\"other\",\"workspace_id\":\""
                                                + WORKSPACE_ID
                                                + "\"}")),
                "did not confirm the requested workspace");
        fails(
                new Settings("invalid-workspace-uuid", row),
                List.of(workspace("corrupt-id")),
                "did not include a valid UUID");
        Settings invalid = new Settings("path-segment", row);
        invalid.workspace = "../other";
        fails(invalid, List.of(), "expected one workspace path segment");
    }

    @Test
    void retriesOnlyReadRequestsAndHonorsProviderMinimumDelay() throws Exception {
        Input row = new Input("record", "file body");
        Settings s = new Settings("read-only-retry", row);
        execute(
                s,
                List.of(
                        workspace().put("status", 429).put("Retry-After", "1"),
                        workspace().put("status", 503).put("Retry-After", "0"),
                        workspace(),
                        upload(s, row, "FAIL")));
        List<String> times = engine.lines(s.name + ".times");
        assertTrue(
                Long.parseLong(times.get(1)) - Long.parseLong(times.get(0)) >= 1000L,
                times.toString());
        Settings deadline = new Settings("read-delay-over-timeout", row);
        deadline.timeout = 3500;
        fails(
                deadline,
                List.of(workspace().put("status", 429).put("Retry-After", "60")),
                "retry delay exceeds request deadline");
    }

    @Test
    void enforcesCertificateAndHostnameChecksAndDoesNotFollowPostRedirects() throws Exception {
        Input row = new Input("record", "file body");
        Settings ca = new Settings("wrong-ca", row);
        ca.certificate = wrongTrust;
        fails(ca, List.of(), "TLS certificate");
        selectIdentity("wrong-name");
        Settings name = new Settings("wrong-name", row);
        name.certificate = wrongNameTrust;
        fails(name, List.of(), "TLS certificate");
        selectIdentity("trusted");
        Settings redirect = new Settings("post-redirect", row);
        fails(
                redirect,
                List.of(
                        workspace(),
                        upload(redirect, row, "FAIL").put("mode", "redirect").put("status", 307)),
                "HTTP 307");
    }

    @Test
    void boundsResponseDecodingAndRequiresValidUtf8JsonBeforeDispatch() throws Exception {
        Input row = new Input("record", "body");
        Settings gzip = new Settings("read-gzip", row);
        execute(
                gzip,
                List.of(
                        workspace().put("mode", "gzip"),
                        upload(gzip, row, "FAIL").put("mode", "gzip")));
        Settings max = new Settings("read-gzip-limit", row);
        max.responseBytes = 1024;
        fails(
                max,
                List.of(
                        workspace()
                                .put(
                                        "response",
                                        "{\"name\":\""
                                                + WORKSPACE
                                                + "\",\"workspace_id\":\""
                                                + WORKSPACE_ID
                                                + "\",\"other\":"
                                                + quote("x".repeat(4096))
                                                + "}")
                                .put("mode", "gzip")),
                "max_response_bytes");
        fails(
                new Settings("invalid-json", row),
                List.of(workspace().put("response", "{\"name\":\"a\",\"name\":\"b\"}")),
                "invalid UTF-8 JSON");
        fails(
                new Settings("invalid-content-type", row),
                List.of(workspace().put("mime", "text/plain")),
                "Content-Type");
    }

    @Test
    void rejectsInvalidSchemaRowKindsAndOversizeUnicodeBeforeUploading() throws Exception {
        Input row = new Input("record", "数据🌏");
        Settings byteLimited = new Settings("utf8-content-limit", row);
        byteLimited.bytes = 8;
        fails(byteLimited, List.of(workspace()), "max_document_bytes");
        Settings metaLimited = new Settings("metadata-limit", row);
        metaLimited.metadataBytes = 256;
        ((ObjectNode) metaLimited.input.get(0).path("fields")).put("tag", "x".repeat(300));
        fails(metaLimited, List.of(workspace()), "max_metadata_bytes");
        Settings key = new Settings("empty-key", new Input(" ", "sample"));
        fails(key, List.of(workspace()), "document key must be a nonempty STRING");
        Settings badColumns = new Settings("wrong-kind-schema", row);
        badColumns.fields.put("document_key", "bigint");
        fails(badColumns, List.of(), "expected a named STRING input column");
        Settings reserve = new Settings("reserved-ownership-field", row);
        reserve.fields.put(OWNER, "string");
        fails(reserve, List.of(), "reserved metadata field");
        for (String kind : List.of("DELETE", "UPDATE_BEFORE", "UPDATE_AFTER")) {
            Settings unsupported =
                    new Settings("rowkind-" + kind, new Input("record", "body", kind));
            fails(unsupported, List.of(), "row kind is unsupported");
        }
        Settings parallel = new Settings("parallel-elision", row);
        // Zeta assigns the sink the parallelism of its upstream action.
        parallel.parallelism = 2;
        fails(parallel, List.of(), "requires sink parallelism 1");
    }

    @Test
    void restoresARealSavepointAndReconcilesTheNextIdenticalDocument() throws Exception {
        Input row = new Input("repeat", "Unicode 数据");
        Settings s = resumable("dedupe-savepoint", row);
        String id = saveAfterFirstWrite(s, List.of(workspace(), upload(s, row, "FAIL")));
        String replay = "dedupe-savepoint-replay";
        program(
                replay,
                List.of(
                        workspace(),
                        upload(s, row, "FAIL").put("status", 409),
                        files(s, row, false, existing(s, row))));
        success(engine.restoreJob(s, id));
        consumed(replay, 3);
    }

    @Test
    void rejectsARecreatedWorkspaceAfterRealCheckpointRecovery() throws Exception {
        Input row = new Input("repeat", "Unicode 数据");
        Settings s = resumable("workspace-savepoint", row);
        String id = saveAfterFirstWrite(s, List.of(workspace(), upload(s, row, "FAIL")));
        String replay = "recreated-workspace";
        program(replay, List.of(workspace(OTHER_ID)));
        failed(engine.restoreJob(s, id), "workspace identity changed");
        consumed(replay, 1);
    }

    @Test
    void restoresCompletedSinkWithoutMakingAnotherUploadWhenAnchorContinues() throws Exception {
        Input row = new Input("complete", "complete document");
        Settings s = new Settings("terminal-savepoint", row);
        s.config = "/deepset-terminal.conf";
        String id = saveAfterFirstWrite(s, List.of(workspace(), upload(s, row, "FAIL")));
        program("terminal-restore", List.of());
        Future<Container.ExecResult> resumed = tasks.submit(() -> engine.restoreJob(s, id));
        try {
            Awaitility.await()
                    .atMost(30, TimeUnit.SECONDS)
                    .until(() -> "RUNNING".equals(engine.getJobStatus(id)));
            long baseline = engine.completedAcrossPipelines(id);
            Awaitility.await()
                    .atMost(35, TimeUnit.SECONDS)
                    .until(() -> engine.completedAcrossPipelines(id) > baseline);
            consumed("terminal-restore", 0);
        } finally {
            if (!resumed.isDone()) {
                engine.cancelJob(id);
            }
            resumed.get(30, TimeUnit.SECONDS);
        }
    }

    @Test
    void completesEmptyInputWithoutAnAuthenticationOrMutationRequest() throws Exception {
        execute(new Settings("empty-input"), List.of());
    }

    @Test
    void packagedWriterPreservesTypedMetadataAndClosesAnInFlightUploadSafely() throws Exception {
        Input row = new Input("probe-document", "packaged body");
        Settings s = new Settings("packaged-content", row);
        program(s.name, List.of(workspace(), upload(s, row, "FAIL")));
        success(engine.probe("state"));
        consumed(s.name, 2);
        String activeUpload = "packaged-cancel";
        program(activeUpload, List.of(workspace(), upload(s, row, "FAIL").put("mode", "trickle")));
        try {
            success(engine.probe("cancel"));
            consumed(activeUpload, 2);
        } finally {
            engine.touch(activeUpload + ".release");
        }
    }

    private Settings resumable(String name, Input row) {
        Settings settings = new Settings(name, row);
        settings.splits = 2;
        // FakeSource also applies this interval after an empty poll at startup.
        // Leave a checkpoint window between splits within the first-write wait.
        settings.interval = 10000;
        return settings;
    }

    private String saveAfterFirstWrite(Settings s, List<ObjectNode> steps) throws Exception {
        program(s.name, steps);
        String id = jobId();
        Future<Container.ExecResult> running = tasks.submit(() -> engine.executeJob(s, id));
        try {
            Awaitility.await()
                    .atMost(30, TimeUnit.SECONDS)
                    .failFast(
                            () -> {
                                if (running.isDone()) {
                                    Container.ExecResult result = running.get();
                                    assertEquals(
                                            0,
                                            result.getExitCode(),
                                            () ->
                                                    result.getStderr()
                                                            .replace(
                                                                    DeepsetPeer.TOKEN,
                                                                    "[redacted]"));
                                    throw new AssertionError(
                                            "Deepset job finished before the expected scripted writes");
                                }
                            })
                    .until(() -> engine.lines(s.name + ".requests").size() == steps.size());
            long baseline = engine.completedAcrossPipelines(id);
            Awaitility.await()
                    .atMost(35, TimeUnit.SECONDS)
                    .until(() -> engine.completedAcrossPipelines(id) > baseline);
            success(engine.savepointJob(id));
            success(running.get(30, TimeUnit.SECONDS));
        } finally {
            if (!running.isDone()) {
                engine.cancelJob(id);
                running.cancel(true);
            }
        }
        consumed(s.name, steps.size());
        return id;
    }

    private void execute(Settings s, List<ObjectNode> steps) throws Exception {
        program(s.name, steps);
        success(run(s));
        consumed(s.name, steps.size());
    }

    private static ObjectNode workspace() {
        return workspace(WORKSPACE_ID);
    }

    private static ObjectNode workspace(String id) {
        return JSON.createObjectNode()
                .put("path", WORKSPACE_PATH)
                .put(
                        "response",
                        "{\"name\":\"" + WORKSPACE + "\",\"workspace_id\":\"" + id + "\"}");
    }

    private static ObjectNode upload(Settings s, Input input, String mode) throws Exception {
        ObjectNode step =
                JSON.createObjectNode()
                        .put("method", "POST")
                        .put("path", FILES)
                        .put("query", "write_mode=" + mode)
                        .put("status", 201)
                        .put("response", "{\"file_id\":\"" + FILE_ID + "\"}");
        ObjectNode body =
                step.putObject("upload").put("name", fileName(s, input)).put("content", input.body);
        body.set("meta", metadata(s, input));
        return step;
    }

    private static ObjectNode files(Settings s, Input input, boolean more, ObjectNode... entries)
            throws Exception {
        ObjectNode response =
                JSON.createObjectNode().put("has_more", more).put("total", entries.length);
        ArrayNode data = response.putArray("data");
        for (ObjectNode entry : entries) {
            data.add(entry);
        }
        return JSON.createObjectNode()
                .put("path", FILES)
                .put("query", "name=" + fileName(s, input) + "&limit=2")
                .put("response", response.toString());
    }

    private static ObjectNode existing(Settings s, Input input) throws Exception {
        ObjectNode data =
                JSON.createObjectNode()
                        .put("name", fileName(s, input))
                        .put("file_id", FILE_ID)
                        .put("size", input.body.getBytes(StandardCharsets.UTF_8).length);
        data.set("meta", metadata(s, input));
        return data;
    }

    private static ObjectNode metadata(Settings s, Input input) throws Exception {
        ObjectNode original = input.fields();
        original.remove("content");
        if (!s.keyField.equals("document_key")) {
            original.set(s.keyField, original.remove("document_key"));
        }
        original.put(OWNER, owner(s, input));
        ObjectNode canonical = JSON.createObjectNode();
        TreeSet<String> fields = new TreeSet<>();
        original.fieldNames().forEachRemaining(fields::add);
        for (String field : fields) {
            canonical.set(field, original.get(field));
        }
        canonical.put(
                REVISION,
                digest(
                        input.body.getBytes(StandardCharsets.UTF_8),
                        JSON.writeValueAsString(canonical).getBytes(StandardCharsets.UTF_8)));
        return canonical;
    }

    private static String owner(Settings s, Input input) throws Exception {
        return digest(
                WORKSPACE_ID.getBytes(StandardCharsets.UTF_8),
                s.namespace.getBytes(StandardCharsets.UTF_8),
                input.key.getBytes(StandardCharsets.UTF_8));
    }

    private static String fileName(Settings s, Input input) throws Exception {
        return "seatunnel-" + owner(s, input) + ".md";
    }

    private static String digest(byte[]... parts) throws Exception {
        MessageDigest sha = MessageDigest.getInstance("SHA-256");
        for (byte[] part : parts) {
            sha.update(ByteBuffer.allocate(4).putInt(part.length).array());
            sha.update(part);
        }
        StringBuilder hex = new StringBuilder();
        for (byte value : sha.digest()) {
            hex.append(String.format("%02x", Byte.toUnsignedInt(value)));
        }
        return hex.toString();
    }

    private static String quote(String text) {
        return JSON.getNodeFactory().textNode(text).toString();
    }

    /**
     * Holds literal source rows shared by the job input and independent multipart expectations.
     *
     * <p>The file metadata contains exact strings, nullable values and a signed 64-bit integer.
     */
    private static final class Input {
        private final String key;
        private final String body;
        private final String kind;

        Input(String key, String body) {
            this(key, body, "INSERT");
        }

        Input(String key, String body, String kind) {
            this.key = key;
            this.body = body;
            this.kind = kind;
        }

        ObjectNode fields() {
            return JSON.createObjectNode()
                    .put("document_key", key)
                    .put("content", body)
                    .put("revision", Long.MAX_VALUE)
                    .put("source_url", "https://deepset-trap.invalid/private")
                    .put("approved", true)
                    .putNull("tag");
        }

        ObjectNode fake() {
            ObjectNode row = JSON.createObjectNode().put("kind", kind);
            row.set("fields", fields());
            return row;
        }
    }

    private void program(String name, List<ObjectNode> steps) throws Exception {
        ArrayNode script = JSON.createArrayNode();
        steps.forEach(script::add);
        Path file = Files.createTempFile(directory, "script-", ".json");
        Files.writeString(file, script.toString());
        engine.install(file, name + ".json");
        Path selected = Files.createTempFile(directory, "active-", ".txt");
        Files.writeString(selected, name);
        engine.install(selected, "active");
        active = name;
    }

    private void selectIdentity(String identity) throws Exception {
        if (identity.equals("trusted") && !engine.exists("identity")) {
            return;
        }
        Path selected = Files.createTempFile(directory, "identity-", ".txt");
        Files.writeString(selected, identity);
        engine.install(selected, "identity");
        Awaitility.await()
                .atMost(10, TimeUnit.SECONDS)
                .until(() -> engine.lines("identity-ready").equals(List.of(identity)));
    }

    private void consumed(String name, int count) throws Exception {
        assertFalse(engine.exists(name + ".invalid"), name);
        assertEquals(count, engine.lines(name + ".requests").size(), name);
    }

    private Container.ExecResult run(Settings settings) throws Exception {
        return engine.executeJob(settings, jobId());
    }

    private void fails(Settings settings, List<ObjectNode> steps, String reason) throws Exception {
        program(settings.name, steps);
        failed(run(settings), reason);
        consumed(settings.name, steps.size());
    }

    private static void failed(Container.ExecResult result, String reason) {
        String output = result.getStdout() + result.getStderr();
        assertNotEquals(0, result.getExitCode(), output);
        assertTrue(output.contains(reason), output);
        assertFalse(output.contains(DeepsetPeer.TOKEN), "authorization token leaked");
        assertFalse(output.contains("private-provider-message"), "provider payload leaked");
    }

    private static String jobId() {
        return Long.toString(
                ThreadLocalRandom.current().nextLong(1_000_000_000_000L, 9_000_000_000_000L));
    }

    private static void success(Container.ExecResult result) {
        assertEquals(0, result.getExitCode(), result.getStdout() + result.getStderr());
    }

    private static String identity(String name, String hostname, String additionalSan)
            throws Exception {
        Path store = directory.resolve(name + ".p12");
        Process keytool =
                new ProcessBuilder(
                                Path.of(System.getProperty("java.home"), "bin", "keytool")
                                        .toString(),
                                "-genkeypair",
                                "-alias",
                                "api",
                                "-keyalg",
                                "RSA",
                                "-keysize",
                                "2048",
                                "-validity",
                                "7",
                                "-dname",
                                "CN=" + hostname,
                                "-ext",
                                "SAN=dns:" + hostname + additionalSan,
                                "-storetype",
                                "PKCS12",
                                "-keystore",
                                store.toString(),
                                "-storepass",
                                DeepsetPeer.PASSWORD,
                                "-keypass",
                                DeepsetPeer.PASSWORD)
                        .redirectErrorStream(true)
                        .start();
        String output = new String(keytool.getInputStream().readAllBytes(), StandardCharsets.UTF_8);
        assertEquals(0, keytool.waitFor(), output);
        KeyStore keys = KeyStore.getInstance("PKCS12");
        try (InputStream input = Files.newInputStream(store)) {
            keys.load(input, DeepsetPeer.PASSWORD.toCharArray());
        }
        Files.writeString(
                directory.resolve(name + ".pem"),
                "-----BEGIN CERTIFICATE-----\n"
                        + Base64.getMimeEncoder(64, new byte[] {'\n'})
                                .encodeToString(keys.getCertificate("api").getEncoded())
                        + "\n-----END CERTIFICATE-----\n");
        return "/tmp/deepset-peer/" + name + ".pem";
    }

    /**
     * Configures one job's resource selection, authorization and read limits.
     *
     * <p>A separate TLS origin is owned by the test container.
     */
    private static final class Settings {
        final String name;
        final ObjectNode fields =
                JSON.createObjectNode()
                        .put("document_key", "string")
                        .put("content", "string")
                        .put("revision", "bigint")
                        .put("source_url", "string")
                        .put("approved", "boolean")
                        .put("tag", "string");
        final ArrayNode input = JSON.createArrayNode();
        String certificate = trust;
        String endpoint = "https://" + DeepsetPeer.HOST;
        String config = "/deepset.conf";
        String mode = "APPEND_DEDUP";
        String namespace = NAMESPACE;
        String workspace = WORKSPACE;
        String keyField = "document_key";
        String contentField = "content";
        int attempts = 4;
        int timeout = 30000;
        int bytes = 16777216;
        int metadataBytes = 32766;
        int responseBytes = 1048576;
        int parallelism = 1;
        int splits = 1;
        long interval;

        Settings(String name, Input... rows) {
            this.name = name;
            for (Input row : rows) {
                input.add(row.fake());
            }
        }

        ObjectNode sourceConfig() {
            ObjectNode src =
                    JSON.createObjectNode()
                            .put("plugin_name", "FakeSource")
                            .put("plugin_output", "input")
                            .put("parallelism", parallelism)
                            .put("row.num", input.isEmpty() ? 0 : splits)
                            .put("split.num", splits)
                            .put("split.read-interval", interval);
            src.putObject("schema").set("fields", fields);
            if (!input.isEmpty()) {
                src.set("rows", input);
            }
            return src;
        }

        ObjectNode sinkConfig() {
            ObjectNode sink =
                    JSON.createObjectNode()
                            .put("plugin_name", "Deepset")
                            .put("workspace", workspace)
                            .put("file_namespace", namespace)
                            .put("endpoint", endpoint)
                            .put("token", DeepsetPeer.TOKEN)
                            .put("trust_certificate", certificate)
                            .put("document_key_field", keyField)
                            .put("content_field", contentField)
                            .put("write_mode", mode)
                            .put("max_read_attempts", attempts)
                            .put("request_timeout_ms", timeout)
                            .put("max_document_bytes", bytes)
                            .put("max_metadata_bytes", metadataBytes)
                            .put("max_response_bytes", responseBytes);
            sink.putArray("plugin_input").add("input");
            return sink;
        }
    }

    /**
     * Hosts normal packaged plugins and independent Java TLS fixtures in one owned worker.
     *
     * <p>DNS and certificate trust overrides apply only to this integration-test container.
     */
    private static final class Engine extends SeaTunnelContainer {
        private static final String PEER = "/tmp/deepset-peer";
        private final Path fixtures;
        private final HttpClient checkpoints =
                HttpClient.newBuilder().connectTimeout(Duration.ofSeconds(5)).build();

        private Engine(Path fixtures) {
            this.fixtures = fixtures;
        }

        /**
         * Passes entry-point variables as argv rather than a logged shell command.
         *
         * <p>This also preserves reserved characters in test credentials and timestamp options.
         */
        @Override
        protected Container.ExecResult executeCommand(
                GenericContainer<?> container, List<String> command)
                throws IOException, InterruptedException {
            return container.execInContainer(command.toArray(new String[0]));
        }

        /**
         * Stages only the owned peer, certificates and existing shaded JSON libraries.
         *
         * <p>The synthetic API hostname resolves to loopback only inside this container.
         */
        @Override
        protected void executeExtraCommands(GenericContainer<?> container)
                throws IOException, InterruptedException {
            super.executeExtraCommands(container);
            container.withExtraHost(DeepsetPeer.HOST, "127.0.0.1");
            container.withExtraHost("deepset-trap.invalid", "127.0.0.1");
            for (String name :
                    List.of(
                            "trusted.p12",
                            "wrong-name.p12",
                            "trusted.pem",
                            "untrusted.pem",
                            "wrong-name.pem")) {
                container.withCopyFileToContainer(
                        MountableFile.forHostPath(fixtures.resolve(name)), PEER + "/" + name);
            }
            try {
                stage(container, DeepsetPeer.class);
                stage(container, DeepsetRecoveryProbe.class);
                Set<Path> jars = new HashSet<>();
                for (Class<?> type :
                        List.of(ObjectMapper.class, JsonFactory.class, JsonProperty.class)) {
                    Path jar =
                            Path.of(
                                    type.getProtectionDomain()
                                            .getCodeSource()
                                            .getLocation()
                                            .toURI());
                    if (jars.add(jar)) {
                        container.withCopyFileToContainer(
                                MountableFile.forHostPath(jar),
                                PEER + "/libs/" + jar.getFileName());
                    }
                }
            } catch (URISyntaxException failure) {
                throw new IOException("Cannot stage the Java Deepset fixture", failure);
            }
        }

        private static void stage(GenericContainer<?> container, Class<?> type)
                throws IOException, URISyntaxException {
            Path folder = Path.of(type.getResource("").toURI());
            try (DirectoryStream<Path> files =
                    Files.newDirectoryStream(folder, type.getSimpleName() + "*.class")) {
                for (Path file : files) {
                    container.withCopyFileToContainer(
                            MountableFile.forHostPath(file),
                            PEER
                                    + "/classes/"
                                    + type.getPackage().getName().replace('.', '/')
                                    + "/"
                                    + file.getFileName());
                }
            }
        }

        private Container.ExecResult peer() throws Exception {
            return server.execInContainer(
                    "java",
                    "-cp",
                    PEER + "/classes:" + PEER + "/libs/*",
                    DeepsetPeer.class.getName(),
                    PEER);
        }

        private Container.ExecResult executeJob(Settings settings, String jobId)
                throws IOException, InterruptedException {
            return runJob(settings, jobId, false);
        }

        private Container.ExecResult restoreJob(Settings settings, String jobId)
                throws IOException, InterruptedException {
            return runJob(settings, jobId, true);
        }

        private Container.ExecResult runJob(Settings settings, String jobId, boolean restore)
                throws IOException, InterruptedException {
            Path template = ContainerUtil.getResourcesFile(settings.config).toPath();
            // Jar discovery reads the resource on the host before starting the SeaTunnel CLI.
            String configText =
                    Files.readString(template)
                            .replace("FakeSource {}", "FakeSource " + settings.sourceConfig())
                            .replace("Deepset {}", "Deepset " + settings.sinkConfig());
            Path config = Files.createTempFile(template.getParent(), "deepset-", ".conf");
            try {
                Files.writeString(config, configText);
                String resource = "/" + config.getFileName();
                return restore
                        ? super.restoreJob(resource, jobId)
                        : super.executeJob(resource, jobId);
            } finally {
                Files.deleteIfExists(config);
            }
        }

        private Container.ExecResult probe(String mode) throws Exception {
            ContainerUtil.copyConnectorJarToContainer(
                    server,
                    "/deepset.conf",
                    getConnectorModulePath(),
                    getConnectorNamePrefix(),
                    getConnectorType(),
                    SEATUNNEL_HOME);
            // Load the connector's matching OkHttp and Okio before the distribution libraries.
            return server.execInContainer(
                    "java",
                    "-cp",
                    PEER
                            + "/classes:"
                            + PEER
                            + "/libs/*:/tmp/seatunnel/connectors/*:"
                            + SEATUNNEL_HOME
                            + "starter/"
                            + getStartModuleName()
                            + ".jar:/tmp/seatunnel/lib/*",
                    DeepsetRecoveryProbe.class.getName(),
                    PEER + "/trusted.pem",
                    mode);
        }

        private void install(Path file, String name) {
            server.copyFileToContainer(MountableFile.forHostPath(file), PEER + "/" + name);
        }

        private void touch(String name) throws Exception {
            success(server.execInContainer("touch", PEER + "/" + name));
        }

        private boolean exists(String name) throws Exception {
            return server.execInContainer("test", "-f", PEER + "/" + name).getExitCode() == 0;
        }

        private List<String> lines(String name) throws Exception {
            if (!exists(name)) {
                return Collections.emptyList();
            }
            Container.ExecResult result = server.execInContainer("cat", PEER + "/" + name);
            success(result);
            return linesOf(result.getStdout());
        }

        private long completedAcrossPipelines(String id) throws Exception {
            URI uri =
                    new URI(
                            "http",
                            null,
                            server.getHost(),
                            server.getMappedPort(8080),
                            "/jobs/checkpoints/" + id,
                            null,
                            null);
            HttpResponse<String> response =
                    checkpoints.send(
                            HttpRequest.newBuilder(uri).timeout(Duration.ofSeconds(5)).build(),
                            BodyHandlers.ofString());
            if (response.statusCode() != 200) {
                return 0L;
            }
            long completed = 0L;
            for (JsonNode pipeline : JSON.readTree(response.body()).path("pipelines")) {
                completed += pipeline.path("counts").path("completed").asLong();
            }
            return completed;
        }

        private static List<String> linesOf(String output) {
            List<String> result = new ArrayList<>();
            for (String line : output.split("\\R")) {
                if (!line.isBlank()) {
                    result.add(line);
                }
            }
            return result;
        }
    }
}
