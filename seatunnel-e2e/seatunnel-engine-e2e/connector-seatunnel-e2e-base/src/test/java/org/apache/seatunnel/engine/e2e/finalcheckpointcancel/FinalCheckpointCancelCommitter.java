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

package org.apache.seatunnel.engine.e2e.finalcheckpointcancel;

import org.apache.seatunnel.api.sink.SinkCommitter;

import lombok.extern.slf4j.Slf4j;

import java.util.Collections;
import java.util.List;

/**
 * Task-local two-phase-commit probe committer: the engine hands it the staged commit info of a
 * checkpoint only once that checkpoint completed, and asks it to abort the staged commit when the
 * checkpoint is aborted, so a recorded commit means the engine published that checkpoint.
 */
@Slf4j
public class FinalCheckpointCancelCommitter implements SinkCommitter<String> {

    private final String probeKey;

    public FinalCheckpointCancelCommitter(String probeKey) {
        this.probeKey = probeKey;
    }

    @Override
    public List<String> commit(List<String> commitInfos) {
        log.warn("Committing commit info {}", commitInfos);
        FinalCheckpointCancelProbe.recorder(probeKey).recordCommit(commitInfos);
        return Collections.emptyList();
    }

    @Override
    public void abort(List<String> commitInfos) {
        FinalCheckpointCancelProbe.recorder(probeKey).recordAbort(commitInfos);
    }
}
