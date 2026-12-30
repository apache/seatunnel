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

package org.apache.seatunnel.engine.server.execution;

import org.apache.seatunnel.common.utils.ExceptionUtils;

import lombok.Data;

import java.io.Serializable;

@Data
public class TaskDeployState implements Serializable {
    // Same as the previously computed value. Keep this UID for compatible field additions; new
    // reference fields deserialize as null when absent from old instances; consumers must handle
    // that null explicitly. Constructors do not supply defaults during deserialization.
    // Incompatible state changes need an explicit versioned serialization contract.
    private static final long serialVersionUID = 2646079648150626562L;

    private final boolean success;
    private final String throwableMsg;
    private final boolean pending;

    public TaskDeployState(boolean success, String throwableMsg) {
        this(success, throwableMsg, false);
    }

    private TaskDeployState(boolean success, String throwableMsg, boolean pending) {
        this.success = success;
        this.throwableMsg = throwableMsg;
        this.pending = pending;
    }

    /** The Worker still owns this request. Query the same attempt without resubmitting it. */
    public static TaskDeployState pending() {
        return new TaskDeployState(false, null, true);
    }

    public static TaskDeployState success() {
        return new TaskDeployState(true, null);
    }

    public static TaskDeployState failed(Throwable e) {
        return new TaskDeployState(false, ExceptionUtils.getMessage(e));
    }
}
