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

package org.apache.seatunnel.connectors.seatunnel.iceberg.sink.commit;

import org.apache.seatunnel.connectors.seatunnel.iceberg.IcebergTableLoader;
import org.apache.seatunnel.connectors.seatunnel.iceberg.config.IcebergSinkConfig;
import org.apache.seatunnel.connectors.seatunnel.iceberg.exception.IcebergConnectorErrorCode;
import org.apache.seatunnel.connectors.seatunnel.iceberg.exception.IcebergConnectorException;
import org.apache.seatunnel.connectors.seatunnel.iceberg.sink.writer.WriteResult;

import org.apache.iceberg.AppendFiles;
import org.apache.iceberg.ContentFile;
import org.apache.iceberg.DataFile;
import org.apache.iceberg.DeleteFile;
import org.apache.iceberg.ManifestContent;
import org.apache.iceberg.ManifestFile;
import org.apache.iceberg.ManifestFiles;
import org.apache.iceberg.OverwriteFiles;
import org.apache.iceberg.RowDelta;
import org.apache.iceberg.Snapshot;
import org.apache.iceberg.SnapshotRef;
import org.apache.iceberg.Table;
import org.apache.iceberg.catalog.TableIdentifier;
import org.apache.iceberg.exceptions.ValidationException;
import org.apache.iceberg.expressions.Expressions;
import org.apache.iceberg.io.CloseableIterable;
import org.apache.iceberg.util.DataFileSet;
import org.apache.iceberg.util.DeleteFileSet;

import lombok.extern.slf4j.Slf4j;

import java.io.ByteArrayOutputStream;
import java.io.DataOutputStream;
import java.io.IOException;
import java.io.Serializable;
import java.io.UncheckedIOException;
import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;

import static java.util.stream.Collectors.joining;
import static java.util.stream.Collectors.toList;

@Slf4j
public class IcebergFilesCommitter implements Serializable {

    private static final long serialVersionUID = 1L;

    public static final String SNAPSHOT_PROPERTY_CHECKPOINT_ID = "seatunnel.checkpoint-id";
    static final String SNAPSHOT_PROPERTY_COMMIT_ID = "seatunnel.commit-ids";
    // Group properties are diagnostics only; file payloads establish publication during replay.
    public static final String SNAPSHOT_PROPERTY_COMMIT_GROUP = "seatunnel.commit-group";
    public static final String SNAPSHOT_PROPERTY_COMMIT_GROUP_COUNT =
            "seatunnel.commit-group-count";
    private static final String COMMIT_ID_VERSION = "v1:";

    private IcebergTableLoader icebergTableLoader;
    private boolean caseSensitive;
    private String branch;
    private boolean overwrite;

    private IcebergFilesCommitter(IcebergSinkConfig config, IcebergTableLoader icebergTableLoader) {
        this.icebergTableLoader = icebergTableLoader;
        this.caseSensitive = config.isCaseSensitive();
        this.branch = config.getCommitBranch();
        this.overwrite = config.isOverwriteModeEnabled();
    }

    public static IcebergFilesCommitter of(
            IcebergSinkConfig config, IcebergTableLoader icebergTableLoader) {
        return new IcebergFilesCommitter(config, icebergTableLoader);
    }

    /** Publishes one group, using its file payload rather than checkpoint ID alone for replay. */
    public void doCommit(List<WriteResult> results, long checkpointId) {
        doCommit(results, checkpointId, 0, 1);
    }

    /**
     * Publishes one group in the caller's generation order. Groups of the same checkpoint are
     * separate snapshots, so a failure may expose a committed prefix until replay finishes. The
     * group ordinal and count are diagnostic snapshot properties, not replay identities; retries
     * are matched against the committed file payloads.
     */
    public void doCommit(List<WriteResult> results, long checkpointId, int group, int groupCount) {
        TableIdentifier tableIdentifier = icebergTableLoader.getTableIdentifier();
        if (group < 0 || group >= groupCount) {
            throw new IcebergConnectorException(
                    IcebergConnectorErrorCode.INVALID_COMMIT_GROUP,
                    String.format(
                            "Invalid Iceberg commit group %d of %d for table %s, branch %s, checkpoint %d",
                            group, groupCount, tableIdentifier, branchName(), checkpointId));
        }
        commit(tableIdentifier, results, checkpointId, group, groupCount, new HashMap<>());
    }

    /** Publishes each generation group in order and reuses immutable legacy file evidence. */
    void doCommitInOrder(List<List<WriteResult>> groups, long checkpointId) {
        if (groups.isEmpty()) {
            return;
        }
        TableIdentifier tableIdentifier = icebergTableLoader.getTableIdentifier();
        if (overwrite && groups.size() > 1) {
            throw new IcebergConnectorException(
                    IcebergConnectorErrorCode.INVALID_COMMIT_GROUP,
                    "Iceberg overwrite requires one commit group for table " + tableIdentifier);
        }
        Map<Long, Set<String>> legacySnapshotFiles = new HashMap<>();
        for (int group = 0; group < groups.size(); group++) {
            commit(
                    tableIdentifier,
                    groups.get(group),
                    checkpointId,
                    group,
                    groups.size(),
                    legacySnapshotFiles);
        }
    }

    /**
     * Retains the existing entry point. Publication is always verified, including ordinary writes
     * and engines that replay through the ordinary commit path.
     */
    public void doCommitInOrder(
            List<List<WriteResult>> groups, long checkpointId, boolean skipCommittedGroups) {
        doCommitInOrder(groups, checkpointId);
    }

    /** Read-only publication probe. The commit path independently rechecks publication. */
    public boolean isAlreadyCommitted(long checkpointId, List<WriteResult> results) {
        return !fileIds(results).isEmpty()
                && pendingResults(
                                icebergTableLoader.getTableIdentifier(),
                                icebergTableLoader.loadTable(),
                                checkpointId,
                                results,
                                new HashMap<>())
                        .isEmpty();
    }

    /**
     * Returns distinct nonempty payloads without publication proof on the selected branch. The
     * refreshed branch's retained ancestry supplies fingerprints or legacy file evidence; expired
     * proof is not reconstructed for positive checkpoint IDs. Legacy partial matches fail rather
     * than replaying an already published subset. This check does not fence concurrent committers:
     * the caller must preserve checkpoint order and external job/attempt ownership through commit.
     */
    private List<WriteResult> pendingResults(
            TableIdentifier tableIdentifier,
            Table table,
            long checkpointId,
            List<WriteResult> results,
            Map<Long, Set<String>> legacySnapshotFiles) {
        table.refresh();
        Set<String> wantedIds = new HashSet<>();
        for (WriteResult result : results) {
            Set<String> files = fileIds(Collections.singletonList(result));
            if (!files.isEmpty()) {
                wantedIds.add(commitId(files));
            }
        }
        Set<String> publishedIds = new HashSet<>();
        List<Snapshot> legacyCandidates = new ArrayList<>();
        Snapshot head = headSnapshot(table);
        Snapshot current = head;
        boolean historyGap = false;
        while (current != null) {
            String publishedId = current.summary().get(SNAPSHOT_PROPERTY_COMMIT_ID);
            boolean fingerprinted =
                    publishedId != null && publishedId.startsWith(COMMIT_ID_VERSION);
            if (fingerprinted) {
                for (String id : publishedId.substring(COMMIT_ID_VERSION.length()).split(",")) {
                    if (wantedIds.contains(id)) {
                        publishedIds.add(id);
                    }
                }
            }
            // Old checkpoints have no payload fingerprint. A checkpoint number only selects
            // candidates: another job may reuse it, so it is never proof of publication.
            if (!fingerprinted
                    && (checkpointId <= 0
                            || String.valueOf(checkpointId)
                                    .equals(
                                            current.summary()
                                                    .get(SNAPSHOT_PROPERTY_CHECKPOINT_ID)))) {
                legacyCandidates.add(current);
            }
            Long parentId = current.parentId();
            current = parentId != null ? table.snapshot(parentId) : null;
            historyGap |= parentId != null && current == null;
        }
        List<WriteResult> pending = new ArrayList<>();
        Set<String> seen = new HashSet<>();
        Set<String> legacyFiles = null;
        for (WriteResult result : results) {
            Set<String> files = fileIds(Collections.singletonList(result));
            if (!files.isEmpty()) {
                String id = commitId(files);
                if (seen.add(id) && !publishedIds.contains(id)) {
                    if (legacyFiles == null) {
                        legacyFiles = new HashSet<>();
                        for (Snapshot snapshot : legacyCandidates) {
                            // Cache only within this call to doCommitInOrder. Only snapshots
                            // still reached from this group's refreshed branch contribute proof.
                            legacyFiles.addAll(
                                    legacySnapshotFiles.computeIfAbsent(
                                            snapshot.snapshotId(),
                                            ignored ->
                                                    legacyFileIds(
                                                            tableIdentifier,
                                                            table,
                                                            checkpointId,
                                                            snapshot)));
                        }
                        // Without an ID, live files can preserve legacy proof across expiration.
                        // Intact ancestry already supplies it; positive IDs never scan live files.
                        if (head != null && checkpointId <= 0 && historyGap) {
                            try {
                                addLiveFiles(table, head, legacyFiles);
                            } catch (RuntimeException e) {
                                throw publicationCheckFailed(tableIdentifier, checkpointId, e);
                            }
                        }
                    }
                    if (!alreadyPublished(tableIdentifier, checkpointId, files, legacyFiles)) {
                        pending.add(result);
                    }
                }
            }
        }
        return pending;
    }

    private Set<String> legacyFileIds(
            TableIdentifier tableIdentifier, Table table, long checkpointId, Snapshot snapshot) {
        try {
            Set<String> files = new HashSet<>();
            for (DataFile file : snapshot.addedDataFiles(table.io())) {
                files.add(fileId(file));
            }
            for (DeleteFile file : snapshot.addedDeleteFiles(table.io())) {
                files.add(fileId(file));
            }
            return files;
        } catch (RuntimeException e) {
            throw publicationCheckFailed(tableIdentifier, checkpointId, e);
        }
    }

    private IcebergConnectorException publicationCheckFailed(
            TableIdentifier tableIdentifier, long checkpointId, RuntimeException cause) {
        return new IcebergConnectorException(
                IcebergConnectorErrorCode.COMMIT_PUBLICATION_STATE_UNCERTAIN,
                String.format(
                        "Cannot establish Iceberg publication for table %s, branch %s, checkpoint %d",
                        tableIdentifier, branchName(), checkpointId),
                cause);
    }

    private static void addLiveFiles(Table table, Snapshot snapshot, Set<String> ids) {
        for (ManifestFile manifest : snapshot.allManifests(table.io())) {
            try {
                if (manifest.content() == ManifestContent.DATA) {
                    try (CloseableIterable<DataFile> files =
                            ManifestFiles.read(manifest, table.io())) {
                        for (DataFile file : files) {
                            ids.add(fileId(file));
                        }
                    }
                } else {
                    try (CloseableIterable<DeleteFile> files =
                            ManifestFiles.readDeleteManifest(manifest, table.io(), table.specs())) {
                        for (DeleteFile file : files) {
                            ids.add(fileId(file));
                        }
                    }
                }
            } catch (IOException e) {
                throw new UncheckedIOException("Cannot establish Iceberg publication state", e);
            }
        }
    }

    private boolean alreadyPublished(
            TableIdentifier tableIdentifier,
            long checkpointId,
            Set<String> files,
            Set<String> publishedFiles) {
        int matches = 0;
        for (String file : files) {
            if (publishedFiles.contains(file)) {
                matches++;
            }
        }
        if (matches == files.size()) {
            return true;
        }
        if (matches > 0) {
            throw new IcebergConnectorException(
                    IcebergConnectorErrorCode.COMMIT_PUBLICATION_STATE_UNCERTAIN,
                    String.format(
                            "Iceberg checkpoint %d is only partially published for table %s, branch %s"
                                    + " (%d of %d files); refusing to replay the whole payload",
                            checkpointId, tableIdentifier, branchName(), matches, files.size()));
        }
        return false;
    }

    private String branchName() {
        return branch == null ? SnapshotRef.MAIN_BRANCH : branch;
    }

    private Snapshot headSnapshot(Table table) {
        if (branch != null) {
            SnapshotRef ref = table.refs().get(branch);
            return ref != null ? table.snapshot(ref.snapshotId()) : null;
        }
        return table.currentSnapshot();
    }

    private static Set<String> fileIds(List<WriteResult> results) {
        Set<String> ids = new HashSet<>();
        for (WriteResult result : results) {
            if (result.getDataFiles() != null) {
                result.getDataFiles().stream()
                        .filter(f -> f.recordCount() > 0)
                        .forEach(f -> ids.add(fileId(f)));
            }
            if (result.getDeleteFiles() != null) {
                result.getDeleteFiles().stream()
                        .filter(f -> f.recordCount() > 0)
                        .forEach(f -> ids.add(fileId(f)));
            }
        }
        return ids;
    }

    private static String commitId(Set<String> files) {
        List<String> sorted = new ArrayList<>(files);
        Collections.sort(sorted);
        return digest(String.join("", sorted).getBytes(StandardCharsets.UTF_8));
    }

    private static String fileId(ContentFile<?> file) {
        // Iceberg file locations are immutable. DVs additionally identify a blob inside a Puffin
        // file; a shared Puffin path alone must not make two different vectors look identical.
        try (ByteArrayOutputStream bytes = new ByteArrayOutputStream();
                DataOutputStream out = new DataOutputStream(bytes)) {
            out.writeInt(file.content().id());
            out.writeInt(file.specId());
            writeString(out, file.path().toString());
            writeString(out, file.format().name());
            out.writeLong(file.recordCount());
            out.writeLong(file.fileSizeInBytes());
            if (file instanceof DeleteFile) {
                DeleteFile delete = (DeleteFile) file;
                writeString(out, delete.referencedDataFile());
                writeString(out, String.valueOf(delete.contentOffset()));
                writeString(out, String.valueOf(delete.contentSizeInBytes()));
            }
            return digest(bytes.toByteArray());
        } catch (IOException e) {
            throw new UncheckedIOException(e);
        }
    }

    private static void writeString(DataOutputStream out, String value) throws IOException {
        if (value == null) {
            out.writeInt(-1);
        } else {
            byte[] bytes = value.getBytes(StandardCharsets.UTF_8);
            out.writeInt(bytes.length);
            out.write(bytes);
        }
    }

    private static String digest(byte[] bytes) {
        try {
            byte[] hash = MessageDigest.getInstance("SHA-256").digest(bytes);
            StringBuilder hex = new StringBuilder(hash.length * 2);
            for (byte value : hash) {
                hex.append(Character.forDigit((value >>> 4) & 0xf, 16));
                hex.append(Character.forDigit(value & 0xf, 16));
            }
            return hex.toString();
        } catch (NoSuchAlgorithmException e) {
            throw new IllegalStateException("SHA-256 is unavailable", e);
        }
    }

    private void commit(
            TableIdentifier tableIdentifier,
            List<WriteResult> results,
            long checkpointId,
            int group,
            int groupCount,
            Map<Long, Set<String>> legacySnapshotFiles) {
        List<DataFile> dataFiles =
                results.stream()
                        .filter(payload -> payload.getDataFiles() != null)
                        .flatMap(payload -> payload.getDataFiles().stream())
                        .filter(dataFile -> dataFile.recordCount() > 0)
                        .collect(toList());

        List<DeleteFile> deleteFiles =
                results.stream()
                        .filter(payload -> payload.getDeleteFiles() != null)
                        .flatMap(payload -> payload.getDeleteFiles().stream())
                        .filter(deleteFile -> deleteFile.recordCount() > 0)
                        .collect(toList());

        if (overwrite && !deleteFiles.isEmpty()) {
            throw new IllegalArgumentException(
                    "iceberg.table.overwrite-mode-enabled cannot commit delete files for table "
                            + tableIdentifier);
        }

        if (dataFiles.isEmpty() && deleteFiles.isEmpty()) {
            log.info(String.format("Nothing to commit to table %s, skipping", tableIdentifier));
        } else {
            Table table = icebergTableLoader.loadTable();
            List<WriteResult> pending =
                    pendingResults(
                            tableIdentifier, table, checkpointId, results, legacySnapshotFiles);
            if (pending.isEmpty()) {
                log.info(
                        "Iceberg payload for table {}, branch {}, checkpoint {} is already published",
                        tableIdentifier,
                        branchName(),
                        checkpointId);
                return;
            }
            if (overwrite && !fileIds(results).equals(fileIds(pending))) {
                throw new IcebergConnectorException(
                        IcebergConnectorErrorCode.COMMIT_PUBLICATION_STATE_UNCERTAIN,
                        "Cannot overwrite table "
                                + tableIdentifier
                                + " on branch "
                                + branchName()
                                + " because the payload is partially published");
            }
            dataFiles =
                    pending.stream()
                            .filter(result -> result.getDataFiles() != null)
                            .flatMap(result -> result.getDataFiles().stream())
                            .filter(file -> file.recordCount() > 0)
                            .collect(toList());
            deleteFiles =
                    pending.stream()
                            .filter(result -> result.getDeleteFiles() != null)
                            .flatMap(result -> result.getDeleteFiles().stream())
                            .filter(file -> file.recordCount() > 0)
                            .collect(toList());
            String ids =
                    COMMIT_ID_VERSION
                            + pending.stream()
                                    .map(
                                            result ->
                                                    commitId(
                                                            fileIds(
                                                                    Collections.singletonList(
                                                                            result))))
                                    .sorted()
                                    .collect(joining(","));
            log.info("do commit table : {}", table.toString());
            if (overwrite) {
                overwriteAll(table, dataFiles, checkpointId, ids);
            } else if (deleteFiles.isEmpty()) {
                AppendFiles append = table.newAppend();
                append.set(SNAPSHOT_PROPERTY_COMMIT_ID, ids);
                if (groupCount > 1) {
                    append.set(SNAPSHOT_PROPERTY_COMMIT_GROUP, String.valueOf(group));
                    append.set(SNAPSHOT_PROPERTY_COMMIT_GROUP_COUNT, String.valueOf(groupCount));
                }
                if (branch != null) {
                    append.toBranch(branch);
                }
                if (checkpointId > 0) {
                    append.set(SNAPSHOT_PROPERTY_CHECKPOINT_ID, String.valueOf(checkpointId));
                }
                dataFiles.forEach(append::appendFile);
                append.commit();
            } else {
                RowDelta delta = table.newRowDelta();
                delta.set(SNAPSHOT_PROPERTY_COMMIT_ID, ids);
                if (groupCount > 1) {
                    delta.set(SNAPSHOT_PROPERTY_COMMIT_GROUP, String.valueOf(group));
                    delta.set(SNAPSHOT_PROPERTY_COMMIT_GROUP_COUNT, String.valueOf(groupCount));
                }
                if (branch != null) {
                    delta.toBranch(branch);
                }
                delta.caseSensitive(caseSensitive);
                if (checkpointId > 0) {
                    delta.set(SNAPSHOT_PROPERTY_CHECKPOINT_ID, String.valueOf(checkpointId));
                }
                dataFiles.forEach(delta::addRows);
                deleteFiles.forEach(delta::addDeletes);
                delta.commit();
            }
        }
    }

    /**
     * Replaces the whole table content in a single snapshot: all current data files are dropped by
     * an always-true row filter, and the files written by this job are added in the same commit.
     * The replacement is fenced to the branch head read here: if a competing writer commits to the
     * branch before this operation applies, the commit fails instead of discarding that payload.
     */
    private void overwriteAll(
            Table table, List<DataFile> dataFiles, long checkpointId, String ids) {
        // Stale equality/position deletes must be dropped as well: they apply to
        // data files of later snapshots and would keep deleting rows of the
        // freshly written files.
        DeleteFileSet staleDeletes = DeleteFileSet.create();
        Snapshot snapshot = headSnapshot(table);
        if (snapshot != null) {
            for (ManifestFile manifest : snapshot.allManifests(table.io())) {
                if (manifest.content() != ManifestContent.DELETES) {
                    continue;
                }
                try (CloseableIterable<DeleteFile> deletes =
                        ManifestFiles.readDeleteManifest(manifest, table.io(), table.specs())) {
                    deletes.forEach(staleDeletes::add);
                } catch (IOException e) {
                    throw new UncheckedIOException(
                            "Failed to read delete manifest " + manifest.path(), e);
                }
            }
        }

        OverwriteFiles ow = table.newOverwrite();
        ow.set(SNAPSHOT_PROPERTY_COMMIT_ID, ids);
        ow.overwriteByRowFilter(Expressions.alwaysTrue());
        ow.deleteFiles(DataFileSet.create(), staleDeletes);
        if (snapshot != null) {
            ow.validateFromSnapshot(snapshot.snapshotId());
        }
        ow.validateNoConflictingData();
        ow.validateNoConflictingDeletes();
        if (branch != null) {
            ow.toBranch(branch);
        }
        if (checkpointId > 0) {
            ow.set(SNAPSHOT_PROPERTY_CHECKPOINT_ID, String.valueOf(checkpointId));
        }
        dataFiles.forEach(ow::addFile);
        try {
            ow.commit();
        } catch (ValidationException e) {
            throw new IcebergConnectorException(
                    IcebergConnectorErrorCode.CONCURRENT_COMMIT_CONFLICT,
                    String.format(
                            "Cannot overwrite table %s on branch %s because concurrent commits moved the branch "
                                    + "from the planned snapshot %s; the competing data is preserved, "
                                    + "re-run the job after the other writer stops",
                            table.name(),
                            branchName(),
                            snapshot != null ? snapshot.snapshotId() : "<empty branch>"),
                    e);
        }
    }
}
