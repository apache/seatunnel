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

package org.apache.seatunnel.connectors.seatunnel.tableaucrm;

import org.apache.seatunnel.shade.com.fasterxml.jackson.databind.JsonNode;
import org.apache.seatunnel.shade.com.fasterxml.jackson.databind.node.ObjectNode;

import org.apache.seatunnel.connectors.seatunnel.tableaucrm.TableauHttp.TableauFailure;

import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.InputStream;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.security.DigestOutputStream;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Base64;
import java.util.HashSet;
import java.util.List;
import java.util.Set;
import java.util.zip.GZIPOutputStream;

/**
 * Stages and processes native Salesforce external data uploads.
 *
 * <p>Only immutable checkpoint-owned handles are eligible for processing. An incomplete or
 * ambiguously acknowledged staging attempt does not confer ownership.
 */
final class TableauApi {
    static final String HEADER = "sobjects/InsightsExternalData";
    static final String PART = "sobjects/InsightsExternalDataPart";
    private static final String STATUS_FIELDS =
            "Id,FileName,EdgemartAlias,EdgemartContainer,Operation,Action,Status,Format";
    private static final String STAGE = "stage upload";
    private static final String PROCESS = "process upload";
    private static final String INSPECT = "inspect owned upload";
    private static final String OWNERSHIP = "verify upload ownership";
    private static final String PARTS = "check owned parts";
    private static final Set<String> WAITING = Set.of("New", "Queued", "InProgress");
    private static final Set<String> FAILURES =
            Set.of("Failed", "CompletedWithWarnings", "NotProcessed");

    private final TableauConfig options;
    private final TableauHttp client;

    TableauApi(TableauConfig options, TableauHttp client) {
        this.options = options;
        this.client = client;
    }

    /**
     * Compresses the entire CSV once before splitting it into contiguous provider parts.
     *
     * <p>A stable owner scope and payload digest permit exact replay recognition even when an
     * ordinary final barrier has no persistent checkpoint storage.
     */
    TableauUpload stage(
            TableauCsv csv, ByteArrayOutputStream contents, long rows, String scope, long startRow)
            throws IOException {
        try (Spool spool = new Spool()) {
            String fingerprint = spool.compress(csv.header, contents);
            long partCount = (Files.size(spool.path) + options.partBytes - 1) / options.partBytes;
            if (partCount < 1L || partCount > TableauConfig.MAX_PARTS) {
                throw TableauHttp.failure(STAGE, "compressed upload exceeds the part count budget");
            }
            String owner = ownerPrefix(scope, startRow);
            String file = owner + "_" + fingerprint;
            long deadline = TableauHttp.after(options.processTimeout);
            JsonNode existing = ownedHeader(owner, deadline);
            if (existing != null) {
                return recovered(existing, scope, file, rows, startRow);
            }
            String alias =
                    options.timestampAlias
                            ? options.dataset + "_" + Instant.now().toEpochMilli()
                            : options.dataset;
            ObjectNode body =
                    TableauHttp.object()
                            .put("Format", "Csv")
                            .put("EdgemartAlias", alias)
                            .put("FileName", file)
                            .put("Operation", options.operation.wire)
                            .put("Action", "None");
            if (csv.metadata != null) {
                body.put(
                        "MetadataJson",
                        Base64.getEncoder()
                                .encodeToString(csv.metadata.getBytes(StandardCharsets.UTF_8)));
            }
            if (options.container != null) {
                body.put("EdgemartContainer", options.container);
            }
            String header = create("create upload header", HEADER, body, deadline);
            List<String> parts = new ArrayList<>((int) partCount);
            Set<String> ids = new HashSet<>();
            try (InputStream input = Files.newInputStream(spool.path)) {
                for (int part = 1; part <= partCount; part++) {
                    byte[] bytes = input.readNBytes(options.partBytes);
                    if (bytes.length == 0) {
                        throw TableauHttp.failure(
                                STAGE, "compressed stream ended before its last part");
                    }
                    String id =
                            create(
                                    "create upload part",
                                    PART,
                                    TableauHttp.object()
                                            .put("InsightsExternalDataId", header)
                                            .put("PartNumber", part)
                                            .put(
                                                    "DataFile",
                                                    Base64.getEncoder().encodeToString(bytes)),
                                    deadline);
                    if (!ids.add(id)) {
                        throw TableauHttp.failure(STAGE, "provider returned a duplicate part ID");
                    }
                    parts.add(id);
                }
            }
            return new TableauUpload(scope, header, alias, file, parts, rows, startRow, false);
        }
    }

    private TableauUpload recovered(
            JsonNode row, String scope, String file, long rows, long startRow) throws IOException {
        if (!file.equals(row.path("FileName").textValue())) {
            throw TableauHttp.failure(OWNERSHIP, "replayed input or checkpoint row range changed");
        }
        TableauUpload upload =
                new TableauUpload(
                        scope,
                        row.path("Id").textValue(),
                        row.path("EdgemartAlias").textValue(),
                        file,
                        List.of(),
                        rows,
                        startRow,
                        true);
        upload.validate(options, scope);
        if (!status(row, upload).submitted) {
            throw TableauHttp.failure(
                    OWNERSHIP,
                    "owned upload has no acknowledged processing; reconcile its staged parts");
        }
        return upload;
    }

    /**
     * Finds at most one provider header in the exact job-and-row-range ownership prefix.
     *
     * <p>Salesforce does not enforce unique file names. A duplicate or incomplete result blocks
     * processing, and this query never searches by dataset alias.
     */
    private JsonNode ownedHeader(String prefix, long deadline) throws IOException {
        String soql =
                "SELECT "
                        + STATUS_FIELDS
                        + " FROM InsightsExternalData WHERE FileName LIKE '"
                        + prefix
                        + "%' LIMIT 2";
        JsonNode page =
                client.get(
                        OWNERSHIP,
                        client.path("query").addQueryParameter("q", soql).build(),
                        deadline);
        JsonNode records = page.path("records");
        if (!page.path("done").isBoolean()
                || !page.path("done").booleanValue()
                || page.hasNonNull("nextRecordsUrl")
                || !page.path("totalSize").isIntegralNumber()
                || !page.path("totalSize").canConvertToInt()
                || !records.isArray()
                || page.path("totalSize").intValue() != records.size()
                || records.size() > 1) {
            throw TableauHttp.failure(OWNERSHIP, "owned header lookup is incomplete or ambiguous");
        }
        return records.isEmpty() ? null : records.get(0);
    }

    private String create(String step, String endpoint, ObjectNode body, long deadline)
            throws IOException {
        JsonNode response =
                client.mutate(step, "POST", client.path(endpoint).build(), body, 201, deadline);
        String id = response.path("id").textValue();
        if (!response.path("success").isBoolean()
                || !response.path("success").booleanValue()
                || !TableauConfig.objectId(id)
                || !response.path("errors").isArray()
                || !response.path("errors").isEmpty()) {
            throw TableauHttp.failure(
                    step, "invalid creation acknowledgement; provider outcome may be unknown");
        }
        return id;
    }

    /**
     * Processes one fully staged upload and waits for its successful terminal status.
     *
     * <p>Salesforce's Process transition makes that record noneditable. Recovery can resume the
     * exact checkpoint-owned header. An ambiguous initial response is checked by reads only.
     */
    void complete(TableauUpload upload, boolean recovered) throws IOException {
        long deadline = TableauHttp.after(options.processTimeout);
        UploadStatus status = read(upload, deadline);
        boolean triggered = status.unsubmitted;
        if (triggered) {
            if (upload.providerAlreadySubmitted) {
                throw TableauHttp.failure(
                        OWNERSHIP, "previously submitted upload reverted to staging");
            }
            JsonNode owned = ownedHeader(upload.ownerPrefix(), deadline);
            if (owned == null || !status(owned, upload).unsubmitted) {
                throw TableauHttp.failure(
                        OWNERSHIP, "owned staging state changed before processing");
            }
            verifyParts(upload, deadline);
            try {
                client.mutate(
                        PROCESS,
                        "PATCH",
                        client.path(HEADER).addPathSegment(upload.id).build(),
                        TableauHttp.object().put("Action", "Process"),
                        204,
                        deadline);
                status = read(upload, deadline);
            } catch (TableauFailure ambiguous) {
                if (!ambiguous.outcomeUnknown) {
                    throw ambiguous;
                }
                // A completed or processing exact upload proves Salesforce accepted the transition.
                try {
                    status = read(upload, deadline);
                } catch (IOException unreadable) {
                    ambiguous.addSuppressed(unreadable);
                    throw ambiguous;
                }
                if (!status.submitted) {
                    throw ambiguous;
                }
            }
        }
        waitForCompletion(upload, status, deadline);
        if (options.dataflow != null && triggered && !recovered) {
            JsonNode result =
                    client.startDataflow(
                            TableauHttp.object()
                                    .put("dataflowId", options.dataflow)
                                    .put("command", "start"),
                            deadline);
            if (!TableauConfig.objectId(result.path("id").textValue())) {
                throw TableauHttp.failure(
                        "start configured dataflow",
                        "invalid start acknowledgement; provider outcome may be unknown");
            }
        }
    }

    /**
     * Waits for the preceding writer-owned upload without authorizing a new process request.
     *
     * <p>Provider mutations to the same dataset remain ordered across engine checkpoints.
     */
    void waitForPrevious(TableauUpload upload) throws IOException {
        long deadline = TableauHttp.after(options.processTimeout);
        waitForCompletion(upload, read(upload, deadline), deadline);
    }

    private void waitForCompletion(TableauUpload upload, UploadStatus status, long deadline)
            throws IOException {
        while (!status.completed) {
            client.waitFor(options.pollInterval, deadline, PROCESS);
            status = read(upload, deadline);
        }
    }

    private UploadStatus read(TableauUpload upload, long deadline) throws IOException {
        JsonNode data =
                client.get(
                        INSPECT,
                        client.path(HEADER)
                                .addPathSegment(upload.id)
                                .addQueryParameter("fields", STATUS_FIELDS)
                                .build(),
                        deadline);
        return status(data, upload);
    }

    private UploadStatus status(JsonNode data, TableauUpload upload) throws IOException {
        if (!upload.id.equals(data.path("Id").textValue())
                || !upload.file.equals(data.path("FileName").textValue())
                || !upload.alias.equals(data.path("EdgemartAlias").textValue())
                || options.container != null
                        && !options.container.equals(data.path("EdgemartContainer").textValue())
                || !options.operation.wire.equals(data.path("Operation").textValue())
                || !"Csv".equals(data.path("Format").textValue())) {
            throw TableauHttp.failure(INSPECT, "header does not match the checkpoint-owned upload");
        }
        String action = data.path("Action").textValue();
        String status = data.path("Status").textValue();
        if (status != null && FAILURES.contains(status)) {
            throw TableauHttp.failure(PROCESS, "provider finished with " + status);
        }
        boolean submitted = "Process".equals(action);
        if (submitted && "Completed".equals(status)) {
            return new UploadStatus(false, true, true);
        }
        if ("None".equals(action) && (data.path("Status").isNull() || "New".equals(status))) {
            return new UploadStatus(true, false, false);
        }
        if (submitted && status != null && WAITING.contains(status)) {
            return new UploadStatus(false, true, false);
        }
        throw TableauHttp.failure(INSPECT, "unknown or inconsistent action and status");
    }

    /**
     * Requires exact, ordered part IDs before granting permission to submit Process.
     *
     * <p>The query is fenced to the previously acknowledged header and never uses a dataset alias.
     */
    private void verifyParts(TableauUpload upload, long deadline) throws IOException {
        String soql =
                "SELECT Id,InsightsExternalDataId,PartNumber FROM InsightsExternalDataPart"
                        + " WHERE InsightsExternalDataId = '"
                        + upload.id
                        + "' ORDER BY PartNumber LIMIT "
                        + (TableauConfig.MAX_PARTS + 1);
        JsonNode page =
                client.get(
                        PARTS, client.path("query").addQueryParameter("q", soql).build(), deadline);
        JsonNode records = page.path("records");
        if (!page.path("done").isBoolean()
                || !page.path("done").booleanValue()
                || page.hasNonNull("nextRecordsUrl")
                || !page.path("totalSize").isIntegralNumber()
                || page.path("totalSize").asLong() != upload.parts.size()
                || !records.isArray()
                || records.size() != upload.parts.size()) {
            throw TableauHttp.failure(PARTS, "part list could not be proven complete");
        }
        for (int index = 0; index < records.size(); index++) {
            JsonNode part = records.get(index);
            if (!upload.parts.get(index).equals(part.path("Id").textValue())
                    || !upload.id.equals(part.path("InsightsExternalDataId").textValue())
                    || !part.path("PartNumber").isIntegralNumber()
                    || part.path("PartNumber").asLong() != index + 1L) {
                throw TableauHttp.failure(PARTS, "part ownership or contiguous numbering changed");
            }
        }
    }

    /**
     * Tracks whether the checked native header is eligible, submitted or completed.
     *
     * <p>Provider status messages are deliberately excluded from caller-visible failures.
     */
    private static final class UploadStatus {
        private final boolean unsubmitted;
        private final boolean submitted;
        private final boolean completed;

        private UploadStatus(boolean unsubmitted, boolean submitted, boolean completed) {
            this.unsubmitted = unsubmitted;
            this.submitted = submitted;
            this.completed = completed;
        }
    }

    static String ownerPrefix(String scope, long startRow) {
        byte[] digest =
                TableauConfig.sha256((scope + "\n" + startRow).getBytes(StandardCharsets.UTF_8));
        return "SeaTunnel" + hexadecimal(digest).substring(0, 32);
    }

    private static MessageDigest hash() throws IOException {
        try {
            return MessageDigest.getInstance("SHA-256");
        } catch (NoSuchAlgorithmException unavailable) {
            throw TableauHttp.failure(STAGE, "SHA-256 is unavailable");
        }
    }

    private static String hexadecimal(byte[] bytes) {
        char[] digits = "0123456789abcdef".toCharArray();
        StringBuilder hex = new StringBuilder(bytes.length * 2);
        for (byte value : bytes) {
            hex.append(digits[(value & 255) >>> 4]).append(digits[value & 15]);
        }
        return hex.toString();
    }

    /**
     * Bounds each scratch file to one validated upload and removes it after staging.
     *
     * <p>The hash covers the exact CSV including its optional header. Compressed bytes are split
     * only after the single gzip member has been closed.
     */
    private static final class Spool implements AutoCloseable {
        private final Path path;

        private Spool() throws IOException {
            path = Files.createTempFile("seatunnel-tableau-", ".gz");
        }

        private String compress(byte[] header, ByteArrayOutputStream content) throws IOException {
            MessageDigest digest = hash();
            try (DigestOutputStream out =
                    new DigestOutputStream(
                            new GZIPOutputStream(Files.newOutputStream(path)), digest)) {
                out.write(header);
                content.writeTo(out);
            }
            return hexadecimal(digest.digest());
        }

        /**
         * Removes the owned compressed scratch file.
         *
         * <p>No bytes from the input dataset are kept in local scratch after staging exits.
         */
        @Override
        public void close() throws IOException {
            Files.deleteIfExists(path);
        }
    }
}
