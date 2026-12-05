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

/** Stable checkpoint state key format referenced by 3.1 recovery and persisted cleanup records. */
public final class CheckpointStateKeys {
    private CheckpointStateKeys() {}

    public static String status(long jobId, int pipelineId) {
        return "checkpoint_state_" + jobId + "_" + pipelineId;
    }

    public static String readyToClose(long jobId, int pipelineId) {
        return status(jobId, pipelineId) + "_ready_to_close";
    }
}
