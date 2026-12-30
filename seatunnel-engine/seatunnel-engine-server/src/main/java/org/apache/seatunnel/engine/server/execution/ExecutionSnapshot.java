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

/**
 * A single local observation of one task-group position. A pending outcome can outlive the active
 * attempt, and a completed task can still own callbacks without being cancelable.
 */
public final class ExecutionSnapshot {
    private final Long active;
    private final Long pending;
    private final Long retained;
    private final boolean deploying;

    public ExecutionSnapshot(Long active, Long pending, Long retained) {
        this(active, pending, retained, false);
    }

    public ExecutionSnapshot(Long active, Long pending, Long retained, boolean deploying) {
        this.deploying = deploying;
        this.active = active;
        this.pending = pending;
        this.retained = retained;
    }

    public boolean active(Long expected) {
        return active != null && (expected == null || active.equals(expected));
    }

    public boolean retained(long executionId) {
        return retained != null && retained == executionId;
    }

    /**
     * Preserve the existing reply types. An execution ID means the Master must wait for the
     * original deployment reply or terminal. Cancellation checks active ownership separately.
     */
    public Object deploymentProbe(Long expected) {
        return deploying && expected != null && active(expected) ? active : probe(expected);
    }

    public Object probe(Long expected) {
        if (active(expected)) {
            return Boolean.TRUE;
        }
        if (pending != null && (expected == null || pending.equals(expected))) {
            return pending;
        }
        return Boolean.FALSE;
    }
}
