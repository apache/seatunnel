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

package org.apache.seatunnel.engine.server.persistence;

import org.apache.seatunnel.engine.server.execution.TaskLocation;

/**
 * Converts task locations embedded in persisted map values. The checkpoint coordinator records the
 * tasks ready to close as a set. WAL replay must rebuild the identities that current members use
 * for set membership, while writes must preserve the task representation readable by 3.1.0.
 */
public interface TaskLocationMapFormat {
    /** Returns the task representation to write into a persisted set. */
    default TaskLocation persisted(TaskLocation key) {
        return key;
    }

    /** Returns the member-side task identity for a location read from storage. */
    default TaskLocation memberKey(TaskLocation persisted) {
        return persisted;
    }
}
