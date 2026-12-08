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

package org.apache.seatunnel.engine.core.checkpoint;

/**
 * Identifies a pending or completed pipeline checkpoint. The job and pipeline scope the checkpoint
 * ID.
 */
public interface Checkpoint {

    /** Returns the identifier allocated by the pipeline checkpoint coordinator. */
    long getCheckpointId();

    /** Returns the pipeline to which this checkpoint belongs. */
    int getPipelineId();

    /** Returns the job that owns the pipeline and its checkpoint state. */
    long getJobId();

    /** Returns the trigger time in milliseconds since the Unix epoch. */
    long getCheckpointTimestamp();

    /** Returns the type used to distinguish periodic, terminal and schema-change barriers. */
    CheckpointType getCheckpointType();
}
