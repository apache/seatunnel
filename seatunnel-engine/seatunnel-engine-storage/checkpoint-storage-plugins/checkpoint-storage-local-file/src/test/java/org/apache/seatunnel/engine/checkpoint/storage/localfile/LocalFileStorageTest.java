/*
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements.  See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership.  The ASF licenses this file
 * to you under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance
 * with the License.  You may obtain a copy of the License at
 *
 *   http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing,
 * software distributed under the License is distributed on an
 * "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
 * KIND, either express or implied.  See the License for the
 * specific language governing permissions and limitations
 * under the License.
 *
 */

package org.apache.seatunnel.engine.checkpoint.storage.localfile;

import org.apache.seatunnel.engine.checkpoint.storage.PipelineState;
import org.apache.seatunnel.engine.checkpoint.storage.exception.CheckpointStorageException;

import org.apache.commons.io.FileUtils;

import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.condition.EnabledOnOs;

import java.io.File;
import java.io.IOException;
import java.util.List;
import java.util.concurrent.atomic.AtomicBoolean;

import static org.junit.jupiter.api.condition.OS.LINUX;
import static org.junit.jupiter.api.condition.OS.MAC;

@EnabledOnOs({LINUX, MAC})
public class LocalFileStorageTest {

    private static LocalFileStorage STORAGE = new LocalFileStorage(null);
    private static final String JOB_ID = "chris";

    @BeforeAll
    public static void setup() throws CheckpointStorageException {
        PipelineState pipelineState =
                PipelineState.builder()
                        .jobId(JOB_ID)
                        .pipelineId(1)
                        .checkpointId(1)
                        .states(new byte[0])
                        .build();
        STORAGE.storeCheckPoint(pipelineState);
        pipelineState.setCheckpointId(2);
        STORAGE.storeCheckPoint(pipelineState);
        pipelineState.setPipelineId(2);
        pipelineState.setCheckpointId(3);
        STORAGE.storeCheckPoint(pipelineState);
    }

    @Test
    public void testGetAllCheckpoints() throws CheckpointStorageException {

        List<PipelineState> pipelineStates = STORAGE.getAllCheckpoints(JOB_ID);
        Assertions.assertEquals(3, pipelineStates.size());
    }

    @Test
    public void testGetLatestCheckpoints() throws CheckpointStorageException {
        List<PipelineState> pipelineStates = STORAGE.getLatestCheckpoint(JOB_ID);
        Assertions.assertEquals(2, pipelineStates.size());
    }

    @Test
    public void testGetLatestCheckpointByJobIdAndPipelineId() throws CheckpointStorageException {
        PipelineState state = STORAGE.getLatestCheckpointByJobIdAndPipelineId(JOB_ID, "1");
        Assertions.assertEquals(2, state.getCheckpointId());
    }

    @Test
    public void testGetCheckpointsByJobIdAndPipelineId() throws CheckpointStorageException {
        List<PipelineState> state = STORAGE.getCheckpointsByJobIdAndPipelineId(JOB_ID, "1");
        Assertions.assertEquals(2, state.size());
    }

    @Test
    public void testFailedWriteDoesNotLeaveACandidateFile() throws Exception {
        String jobId = "failed-write-job";
        LocalFileStorage storage =
                new LocalFileStorage(null) {
                    @Override
                    void writeCheckPointData(File file, byte[] datas) throws IOException {
                        // A write that fails after the file was created and partially filled.
                        FileUtils.writeByteArrayToFile(file, new byte[] {1, 2, 3});
                        throw new IOException("injected write failure");
                    }
                };
        File jobDir = new File(storage.getStorageParentDirectory() + jobId);
        FileUtils.forceMkdir(jobDir);
        PipelineState state =
                PipelineState.builder()
                        .jobId(jobId)
                        .pipelineId(1)
                        .checkpointId(1)
                        .states(new byte[0])
                        .build();

        CheckpointStorageException failure =
                Assertions.assertThrows(
                        CheckpointStorageException.class, () -> storage.storeCheckPoint(state));

        Assertions.assertTrue(
                failure.getMessage().startsWith("Failed to write checkpoint data to file"));
        Assertions.assertEquals("injected write failure", failure.getCause().getMessage());
        Assertions.assertEquals(0, jobDir.listFiles().length);
        FileUtils.deleteDirectory(jobDir);
    }

    @Test
    public void testFailedWriteDoesNotTruncateAnExistingCheckpoint() throws Exception {
        String jobId = "same-destination";
        String checkpointName = "fixed-name.ser";
        LocalFileStorage storage =
                new LocalFileStorage(null) {
                    @Override
                    public String getCheckPointName(PipelineState state) {
                        // Force both writers onto the same destination so the reservation
                        // boundary is exercised instead of a random-name collision.
                        return checkpointName;
                    }

                    @Override
                    void writeCheckPointData(File file, byte[] datas) throws IOException {
                        FileUtils.writeByteArrayToFile(file, new byte[] {9});
                        throw new IOException("injected write failure");
                    }
                };
        File jobDir = new File(storage.getStorageParentDirectory() + jobId);
        FileUtils.forceMkdir(jobDir);
        // A completed checkpoint of another writer already occupies the destination.
        File existing = new File(jobDir, checkpointName);
        byte[] completed = new byte[] {4, 2};
        FileUtils.writeByteArrayToFile(existing, completed);
        PipelineState state =
                PipelineState.builder()
                        .jobId(jobId)
                        .pipelineId(1)
                        .checkpointId(1)
                        .states(new byte[0])
                        .build();

        CheckpointStorageException failure =
                Assertions.assertThrows(
                        CheckpointStorageException.class, () -> storage.storeCheckPoint(state));

        Assertions.assertTrue(failure.getMessage().startsWith("Checkpoint file already exists"));
        // The occupied destination is neither truncated nor deleted.
        Assertions.assertArrayEquals(completed, FileUtils.readFileToByteArray(existing));
        Assertions.assertEquals(1, jobDir.listFiles().length);
        FileUtils.deleteDirectory(jobDir);
    }

    @Test
    public void testFailedWriteKeepsEarlierCheckpoints() throws Exception {
        String jobId = "failed-write-keeps-earlier";
        AtomicBoolean failNextWrite = new AtomicBoolean(false);
        LocalFileStorage storage =
                new LocalFileStorage(null) {
                    @Override
                    void writeCheckPointData(File file, byte[] datas) throws IOException {
                        if (failNextWrite.get()) {
                            FileUtils.writeByteArrayToFile(file, new byte[] {9});
                            throw new IOException("injected write failure");
                        }
                        super.writeCheckPointData(file, datas);
                    }
                };
        FileUtils.forceMkdir(new File(storage.getStorageParentDirectory() + jobId));
        PipelineState stored =
                PipelineState.builder()
                        .jobId(jobId)
                        .pipelineId(1)
                        .checkpointId(1)
                        .states(new byte[0])
                        .build();
        storage.storeCheckPoint(stored);

        failNextWrite.set(true);
        PipelineState failed =
                PipelineState.builder()
                        .jobId(jobId)
                        .pipelineId(1)
                        .checkpointId(2)
                        .states(new byte[0])
                        .build();
        Assertions.assertThrows(
                CheckpointStorageException.class, () -> storage.storeCheckPoint(failed));

        List<PipelineState> remaining = storage.getAllCheckpoints(jobId);
        Assertions.assertEquals(1, remaining.size());
        Assertions.assertEquals(1, remaining.get(0).getCheckpointId());
        storage.deleteCheckpoint(jobId);
    }

    @AfterAll
    public static void teardown() {
        STORAGE.deleteCheckpoint(JOB_ID);
    }
}
