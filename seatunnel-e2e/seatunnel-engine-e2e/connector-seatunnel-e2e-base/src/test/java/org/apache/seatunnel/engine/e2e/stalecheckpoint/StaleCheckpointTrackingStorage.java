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

package org.apache.seatunnel.engine.e2e.stalecheckpoint;

import org.apache.seatunnel.engine.checkpoint.storage.PipelineState;
import org.apache.seatunnel.engine.checkpoint.storage.exception.CheckpointStorageException;
import org.apache.seatunnel.engine.checkpoint.storage.localfile.LocalFileStorage;

import java.util.Map;

/**
 * Real local-file checkpoint storage that records every durable checkpoint write.
 *
 * <p>The engine under test keeps writing into the same per-job directory across savepoint restores
 * and reuses the checkpoint ids of the restored lineage, so a checkpoint id alone cannot tell a
 * checkpoint written by the superseded attempt from one written by the current attempt. The write
 * order, recorded here, can.
 */
public class StaleCheckpointTrackingStorage extends LocalFileStorage {

    public StaleCheckpointTrackingStorage(Map<String, String> configuration) {
        super(configuration);
    }

    @Override
    public String storeCheckPoint(PipelineState state) throws CheckpointStorageException {
        String location = super.storeCheckPoint(state);
        // Record only after the write succeeded: the probe must describe durable state.
        StaleCheckpointStorageProbe.recordStore(state);
        return location;
    }
}
