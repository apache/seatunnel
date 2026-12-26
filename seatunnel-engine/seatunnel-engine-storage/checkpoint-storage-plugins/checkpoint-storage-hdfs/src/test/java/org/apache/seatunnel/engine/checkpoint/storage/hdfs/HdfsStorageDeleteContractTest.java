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

package org.apache.seatunnel.engine.checkpoint.storage.hdfs;

import org.apache.seatunnel.engine.checkpoint.storage.exception.CheckpointStorageException;

import org.apache.hadoop.fs.FileStatus;
import org.apache.hadoop.fs.FileSystem;
import org.apache.hadoop.fs.Path;

import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.mockito.Mockito;

import java.io.IOException;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.Map;

/**
 * Pins the batch-delete contract of {@link HdfsStorage} through the public {@code fs} field, so the
 * contract is verified against a controlled file system instead of a live cluster.
 *
 * <p>The contract: the call may only return normally when every requested file is absent
 * afterwards; a file that cannot be deleted makes the call throw so the caller keeps that
 * checkpoint in its retention ledger and retries it in the next cycle; and a requested file that is
 * already absent counts as deleted, so a retry after a partially successful cycle stays idempotent.
 * The id-based {@code deleteCheckpoint} resolves the requested ids against the files of the job
 * namespace, while {@code deleteCheckpointByStorageNames} receives the names {@code
 * storeCheckPoint} returned and deletes the files directly without that enumeration.
 */
public class HdfsStorageDeleteContractTest {

    private static final String JOB_ID = "delete-contract-job";
    private static final String PIPELINE_ID = "1";

    private HdfsStorage storage;
    private FileSystem fs;
    private Path parentPath;

    @TempDir java.nio.file.Path tempDir;

    @BeforeEach
    public void setUp() throws Exception {
        Map<String, String> config = new HashMap<>();
        config.put("namespace", tempDir.toString());
        config.put("storage.type", "local");
        storage = new HdfsStorage(config);
        fs = Mockito.mock(FileSystem.class);
        storage.fs = fs;
        parentPath = new Path(storage.getStorageParentDirectory() + JOB_ID);
    }

    private static FileStatus statusOfFile(String parentPath, String fileName) {
        return new FileStatus(1, false, 1, 1024, 0, new Path(parentPath + "/" + fileName));
    }

    /** A checkpoint that is already absent counts as deleted: the retry stays idempotent. */
    @Test
    public void testIdBasedDeleteTreatsAnAbsentNamespaceAsFullyDeleted() throws Exception {
        // The mocked file system reports no namespace, so every requested id is already absent.
        Assertions.assertDoesNotThrow(
                () -> storage.deleteCheckpoint(JOB_ID, PIPELINE_ID, Arrays.asList("7", "8")));
        Mockito.verify(fs, Mockito.never()).delete(Mockito.any(Path.class), Mockito.anyBoolean());
    }

    /** The id-based delete removes exactly the files whose pipeline and id match the request. */
    @Test
    public void testIdBasedDeleteDeletesOnlyTheRequestedFiles() throws Exception {
        Mockito.when(fs.exists(parentPath)).thenReturn(true);
        String parent = parentPath.toString();
        Mockito.when(fs.listStatus(Mockito.eq(parentPath), Mockito.any()))
                .thenReturn(
                        new FileStatus[] {
                            statusOfFile(parent, "100-5-1-7.ser"),
                            statusOfFile(parent, "200-6-1-8.ser")
                        });
        Mockito.when(fs.delete(Mockito.any(Path.class), Mockito.anyBoolean())).thenReturn(true);

        storage.deleteCheckpoint(JOB_ID, PIPELINE_ID, Collections.singletonList("7"));

        Mockito.verify(fs).delete(new Path(parent + "/100-5-1-7.ser"), false);
        Mockito.verify(fs, Mockito.never()).delete(new Path(parent + "/200-6-1-8.ser"), false);
    }

    /** A file the file system refuses to delete surfaces as a failure naming that checkpoint. */
    @Test
    public void testIdBasedDeleteSurfacesARefusedDeletion() throws Exception {
        Mockito.when(fs.exists(parentPath)).thenReturn(true);
        String parent = parentPath.toString();
        Mockito.when(fs.listStatus(Mockito.eq(parentPath), Mockito.any()))
                .thenReturn(new FileStatus[] {statusOfFile(parent, "100-5-1-7.ser")});
        Mockito.when(fs.delete(Mockito.any(Path.class), Mockito.anyBoolean())).thenReturn(false);

        CheckpointStorageException failure =
                Assertions.assertThrows(
                        CheckpointStorageException.class,
                        () ->
                                storage.deleteCheckpoint(
                                        JOB_ID, PIPELINE_ID, Collections.singletonList("7")));
        Assertions.assertTrue(
                failure.getMessage().startsWith("Failed to delete the checkpoint files"),
                "an incomplete deletion must surface as a failure: " + failure.getMessage());
        Assertions.assertTrue(
                failure.getMessage().contains("[7]"),
                "the failed checkpoint id must be reported: " + failure.getMessage());
    }

    /**
     * The name-based delete receives the names {@code storeCheckPoint} returned, so it deletes the
     * files directly: no namespace listing happens on this path.
     */
    @Test
    public void testNameBasedDeleteDeletesTheFileBehindEveryName() throws Exception {
        Mockito.when(fs.exists(Mockito.any(Path.class))).thenReturn(true);
        Mockito.when(fs.delete(Mockito.any(Path.class), Mockito.anyBoolean())).thenReturn(true);

        storage.deleteCheckpointByStorageNames(
                JOB_ID, PIPELINE_ID, Arrays.asList("100-5-1-7.ser", "200-6-1-8.ser"));

        String parent = parentPath.toString();
        Mockito.verify(fs).delete(new Path(parent + "/100-5-1-7.ser"), false);
        Mockito.verify(fs).delete(new Path(parent + "/200-6-1-8.ser"), false);
        // The name-based delete must not resolve the names against the job namespace.
        Mockito.verify(fs, Mockito.never()).listStatus(Mockito.any(Path.class), Mockito.any());
    }

    /** A name whose file is already absent counts as deleted, so the retry stays idempotent. */
    @Test
    public void testNameBasedDeleteTreatsAnAbsentFileAsDeleted() throws Exception {
        Mockito.when(fs.exists(Mockito.any(Path.class))).thenReturn(false);

        Assertions.assertDoesNotThrow(
                () ->
                        storage.deleteCheckpointByStorageNames(
                                JOB_ID, PIPELINE_ID, Collections.singletonList("100-5-1-7.ser")));
        Mockito.verify(fs, Mockito.never()).delete(Mockito.any(Path.class), Mockito.anyBoolean());
    }

    /**
     * A partially successful cycle reports exactly the names it could not delete, so the caller
     * keeps those checkpoints and retries them while dropping the absent ones.
     */
    @Test
    public void testNameBasedDeleteReportsOnlyTheFailedNames() throws Exception {
        Mockito.when(fs.exists(Mockito.any(Path.class))).thenReturn(false).thenReturn(true);
        Mockito.when(fs.delete(Mockito.any(Path.class), Mockito.anyBoolean())).thenReturn(false);

        CheckpointStorageException failure =
                Assertions.assertThrows(
                        CheckpointStorageException.class,
                        () ->
                                storage.deleteCheckpointByStorageNames(
                                        JOB_ID,
                                        PIPELINE_ID,
                                        Arrays.asList("100-5-1-7.ser", "200-6-1-8.ser")));
        Assertions.assertTrue(
                failure.getMessage().startsWith("Failed to delete the checkpoint files"),
                "an incomplete deletion must surface as a failure: " + failure.getMessage());
        Assertions.assertTrue(
                failure.getMessage().contains("200-6-1-8.ser"),
                "the refused name must be reported: " + failure.getMessage());
        Assertions.assertFalse(
                failure.getMessage().contains("100-5-1-7.ser"),
                "an already absent name must not be reported as a failure: "
                        + failure.getMessage());
    }

    /** A file system error while deleting surfaces as a failure naming that checkpoint. */
    @Test
    public void testNameBasedDeleteSurfacesAFileSystemError() throws Exception {
        Mockito.when(fs.exists(Mockito.any(Path.class))).thenReturn(true);
        Mockito.when(fs.delete(Mockito.any(Path.class), Mockito.anyBoolean()))
                .thenThrow(new IOException("connection lost"));

        CheckpointStorageException failure =
                Assertions.assertThrows(
                        CheckpointStorageException.class,
                        () ->
                                storage.deleteCheckpointByStorageNames(
                                        JOB_ID, PIPELINE_ID, Collections.singletonList("7.ser")));
        Assertions.assertTrue(
                failure.getMessage().startsWith("Failed to delete the checkpoint files"),
                "an incomplete deletion must surface as a failure: " + failure.getMessage());
    }
}
