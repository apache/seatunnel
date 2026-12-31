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

package org.apache.seatunnel.engine.server.checkpoint;

import lombok.Data;
import lombok.ToString;

import java.io.Serializable;
import java.util.List;

/**
 * What one subtask of an action adds to a checkpoint.
 *
 * <p>Stored checkpoints number these fields in the order they are declared, so a new field must be
 * added after the existing ones.
 */
@Data
@ToString(exclude = {"state", "commitInfo"})
public class ActionSubtaskState implements Serializable {
    private static final long serialVersionUID = 1L;
    private final ActionStateKey stateKey;
    private final int index;
    private final List<byte[]> state;

    /**
     * The serialized commit info a sink writer prepared for this checkpoint, kept when the sink
     * commits through a {@code SinkCommitter} in the writer's own task, so that the commit can be
     * repeated after a restore. It is {@code null} for every other action, when the writer had
     * nothing to commit, and in a checkpoint written before this field existed.
     */
    private final byte[] commitInfo;

    public ActionSubtaskState(ActionStateKey stateKey, int index, List<byte[]> state) {
        this(stateKey, index, state, null);
    }

    public ActionSubtaskState(
            ActionStateKey stateKey, int index, List<byte[]> state, byte[] commitInfo) {
        this.stateKey = stateKey;
        this.index = index;
        this.state = state;
        this.commitInfo = commitInfo;
    }
}
