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
 * Job lifecycle state stored in the authoritative metadata.
 *
 * <p>The kernel deliberately owns this enum instead of depending on the engine's business types, so
 * the arbitration state machine can be replayed without the business classpath. The names mirror
 * {@code org.apache.seatunnel.engine.common.job.JobStatus}; the business layer maps one to the
 * other mechanically.
 */
@Experimental
public enum JobLifecycleState {
    INITIALIZING(false),
    CREATED(false),
    PENDING(false),
    SCHEDULED(false),
    RUNNING(false),
    FAILING(false),
    FAILED(true),
    DOING_SAVEPOINT(false),
    SAVEPOINT_DONE(true),
    CANCELING(false),
    CANCELED(true),
    FINISHED(true),
    UNKNOWABLE(true);

    private final boolean terminal;

    JobLifecycleState(boolean terminal) {
        this.terminal = terminal;
    }

    /** @return whether no further state change is allowed for this job */
    public boolean isTerminal() {
        return terminal;
    }
}
