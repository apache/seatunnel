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

package org.apache.seatunnel.engine.checkpoint.storage.hdfs;

import org.apache.seatunnel.engine.checkpoint.storage.PipelineState;
import org.apache.seatunnel.engine.checkpoint.storage.exception.CheckpointStorageException;

import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.condition.EnabledOnOs;
import org.junit.jupiter.api.condition.OS;

import java.util.HashMap;

@EnabledOnOs({OS.LINUX, OS.MAC})
public class LocalFileCheckPointTest extends AbstractFileCheckPointTest {

    @Test
    void confirmsCheckpointDeletionOnlyAfterTheLastPipelineIsGone()
            throws CheckpointStorageException {
        String job = java.util.UUID.randomUUID().toString();
        try {
            for (int pipeline = 1; pipeline <= 2; pipeline++) {
                STORAGE.storeCheckPoint(
                        PipelineState.builder()
                                .jobId(job)
                                .pipelineId(pipeline)
                                .checkpointId(7L)
                                .states(new byte[0])
                                .build());
            }
            Assertions.assertTrue(STORAGE.mayContainCheckpoint(job, "1", "7"));
            Assertions.assertFalse(STORAGE.mayContainCheckpoint(job, "1", "8"));
            STORAGE.deleteCheckpoint(job, "1", "7");
            Assertions.assertFalse(STORAGE.mayContainCheckpoint(job, "1", "7"));
            Assertions.assertTrue(STORAGE.mayContainCheckpoint(job, "2", "7"));
            Assertions.assertFalse(STORAGE.isJobCheckpointDeletionConfirmed(job));
            STORAGE.deleteCheckpoint(job);
            Assertions.assertTrue(STORAGE.isJobCheckpointDeletionConfirmed(job));
        } finally {
            STORAGE.deleteCheckpoint(job);
        }
    }

    @BeforeAll
    public static void setup() throws CheckpointStorageException {
        HashMap config = new HashMap();
        config.put("namespace", "/tmp/");
        config.put("disable.cache", "false");
        STORAGE = new HdfsStorage(config);
        initStorageData();
    }
}
