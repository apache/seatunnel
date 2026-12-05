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

package org.apache.seatunnel.engine.common.config.server;

import org.apache.seatunnel.engine.common.config.spec.WorkerSpecification;

import lombok.EqualsAndHashCode;
import lombok.Getter;

import java.io.Serializable;
import java.util.Objects;

/**
 * Immutable result of resolving a job's dedicated worker request.
 *
 * <p>The coordinator can persist this plan with the job, so a coordinator switch does not recompute
 * a different specification or count from a different node's defaults.
 */
@Getter
@EqualsAndHashCode
public final class ResolvedWorkerPlan implements Serializable {

    private static final long serialVersionUID = 1L;

    private final int requiredSlots;
    private final WorkerSpecification workerSpecification;
    private final int workerCount;

    /**
     * Validates one resolved plan.
     *
     * @param requiredSlots slots the job needs
     * @param workerSpecification specification of each worker
     * @param workerCount derived worker count
     */
    public ResolvedWorkerPlan(
            int requiredSlots, WorkerSpecification workerSpecification, int workerCount) {
        if (requiredSlots <= 0) {
            throw new IllegalArgumentException("requiredSlots must be positive");
        }
        if (workerCount <= 0) {
            throw new IllegalArgumentException("workerCount must be positive");
        }
        this.requiredSlots = requiredSlots;
        this.workerSpecification =
                Objects.requireNonNull(workerSpecification, "workerSpecification");
        this.workerCount = workerCount;
    }
}
