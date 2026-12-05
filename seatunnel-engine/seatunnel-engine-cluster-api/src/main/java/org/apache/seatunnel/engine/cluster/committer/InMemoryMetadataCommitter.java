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

package org.apache.seatunnel.engine.cluster.committer;

import org.apache.seatunnel.api.annotation.Experimental;
import org.apache.seatunnel.engine.cluster.metadata.MetadataRecord;
import org.apache.seatunnel.engine.cluster.metadata.MetadataStateMachine;

import java.util.List;
import java.util.Objects;

/**
 * Applies metadata batches directly to a local state machine.
 *
 * <p>Used by local mode, deterministic simulation and tests. It provides the same atomic-batch
 * contract as the quorum committer, so repositories and business code do not know which one they
 * are talking to.
 */
@Experimental
public final class InMemoryMetadataCommitter implements MetadataCommitter {

    private final MetadataStateMachine stateMachine;

    public InMemoryMetadataCommitter(MetadataStateMachine stateMachine) {
        this.stateMachine = Objects.requireNonNull(stateMachine, "stateMachine");
    }

    @Override
    public void commit(List<MetadataRecord> records) {
        if (records == null || records.isEmpty()) {
            throw new IllegalArgumentException("Cannot commit an empty metadata batch");
        }
        stateMachine.applyBatch(records);
    }
}
