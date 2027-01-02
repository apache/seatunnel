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

package org.apache.seatunnel.engine.e2e.partialack;

import lombok.AllArgsConstructor;
import lombok.Data;
import lombok.NoArgsConstructor;

import java.io.Serializable;

/**
 * Writer state of the partial-ack probe sink: the writer's subtask index, the number of rows it had
 * consumed and the checkpoint id the state was snapshotted for.
 *
 * <p>The value equality is the point: the E2E compares the states the writers returned from {@code
 * snapshotState} with the states the checkpoint storage actually persisted, so a checkpoint that
 * was published from a subset of the subtask acknowledgements is visible as a missing or mismatched
 * per-subtask state.
 */
@Data
@NoArgsConstructor
@AllArgsConstructor
public class PartialAckWriterState implements Serializable {

    private static final long serialVersionUID = 1L;

    /** Parallelism index of the writer that produced this state. */
    private int subtaskIndex;

    /** Rows the writer had consumed when the state was snapshotted. */
    private long rows;

    /** Checkpoint id the state belongs to. */
    private long checkpointId;
}
