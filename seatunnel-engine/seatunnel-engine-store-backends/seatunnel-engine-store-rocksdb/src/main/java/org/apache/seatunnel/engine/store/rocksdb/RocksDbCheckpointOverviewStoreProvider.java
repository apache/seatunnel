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

package org.apache.seatunnel.engine.store.rocksdb;

import org.apache.seatunnel.api.annotation.Experimental;
import org.apache.seatunnel.engine.server.common.statestore.checkpoint.CheckpointOverviewStateStore;
import org.apache.seatunnel.engine.store.CheckpointOverviewStoreProvider;

import java.nio.file.Path;
import java.util.UUID;

/**
 * Opens a local RocksDB store for checkpoint monitoring summaries in one coordinator term.
 * Successive coordinators build their own monitoring views from new reports.
 */
@Experimental
public final class RocksDbCheckpointOverviewStoreProvider
        implements CheckpointOverviewStoreProvider {
    @Override
    public String identifier() {
        return RocksDbBackendOptions.IDENTIFIER;
    }

    @Override
    public CheckpointOverviewStateStore open(Path directory, UUID term) {
        return RocksDbCheckpointOverviewStore.openForCoordinatorTerm(directory, term);
    }
}
