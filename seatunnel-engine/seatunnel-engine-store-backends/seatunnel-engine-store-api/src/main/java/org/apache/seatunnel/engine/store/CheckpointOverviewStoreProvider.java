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

package org.apache.seatunnel.engine.store;

import org.apache.seatunnel.engine.server.common.statestore.checkpoint.CheckpointOverviewStateStore;

import java.nio.file.Path;
import java.util.UUID;

/**
 * Creates the member-local view of checkpoint progress for one coordinator term. The engine reads
 * completed checkpoint payloads from its configured checkpoint storage when restoring a job.
 */
public interface CheckpointOverviewStoreProvider {
    /** Returns the stable identifier of this checkpoint overview implementation. */
    String identifier();

    /**
     * Opens the member directory for the specified term. A successor starts with an empty
     * monitoring view. The caller closes its current handle before opening the next term.
     *
     * @param directory a directory reserved for this provider, cluster and member
     * @param term token identifying the coordinator's tenure as the active master
     * @return a store owned by the caller, which must close it on role loss
     */
    CheckpointOverviewStateStore open(Path directory, UUID term);
}
