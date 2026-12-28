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

package org.apache.seatunnel.engine.cluster.metadata;

import org.apache.seatunnel.api.annotation.Experimental;

/**
 * Stable identifier of a metadata record type.
 *
 * <p>The numeric id is part of the on-disk log and snapshot format. It must never be reused or
 * renumbered; new record types take the next free id. The encoded value is the enum's {@link
 * #id()}, not its ordinal, so reordering the constants is safe.
 */
@Experimental
public enum MetadataRecordType {
    JOB_SUBMITTED(1),
    JOB_STATE_CHANGED(2),
    JOB_REMOVED(3),
    PIPELINE_STATE_CHANGED(4),
    TASK_GROUP_STATE_CHANGED(5),
    SLOT_ASSIGNED(6),
    SLOT_RELEASED(7),
    CHECKPOINT_COMPLETED(8),
    CHECKPOINT_COORDINATOR_STATE_CHANGED(9),
    ERROR_HANDLER_COUNTER_CHANGED(10),
    CLEANUP_PENDING(11),
    CLEANUP_DONE(12),
    CONNECTOR_JAR_REF_CHANGED(13),
    JOB_FINISHED(14),
    WORKER_REGISTERED(15),
    WORKER_FENCED(16),
    WORKER_REMOVED(17),
    ID_BLOCK_ALLOCATED(18),
    FEATURE_LEVEL_CHANGED(19),
    CONTROLLER_SET_CHANGED(20),
    PURGE_FINISHED_JOBS(21);

    private final int id;

    MetadataRecordType(int id) {
        this.id = id;
    }

    /** @return stable numeric id used by the log and snapshot encoding */
    public int id() {
        return id;
    }

    /**
     * Resolves a record type by its stable id.
     *
     * @param id numeric id
     * @return the matching type
     * @throws IllegalArgumentException when the id is unknown, which means the log was written by
     *     an incompatible version
     */
    public static MetadataRecordType fromId(int id) {
        for (MetadataRecordType type : values()) {
            if (type.id == id) {
                return type;
            }
        }
        throw new IllegalArgumentException("Unknown metadata record type id: " + id);
    }
}
