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

package org.apache.seatunnel.resource.process.worker.executor;

import org.apache.seatunnel.engine.server.execution.ExecutionState;
import org.apache.seatunnel.engine.server.execution.TaskDeployState;
import org.apache.seatunnel.engine.server.execution.TaskGroupLocation;
import org.apache.seatunnel.engine.server.task.TaskGroupImmutableInformation;

/**
 * The local execution of one physical vertex attempt. Like PhysicalVertex, state transitions drive
 * deployment and cancellation. Only the master decides when to retry a failed execution.
 */
final class TaskGroupExecution {
    private final TaskGroupLocation group;
    private final long executionId;
    private final ExecutorTaskService tasks;
    private TaskGroupImmutableInformation deployment;
    private TaskDeployState result;
    private ExecutionState state = ExecutionState.CREATED;

    TaskGroupExecution(TaskGroupImmutableInformation deployment, ExecutorTaskService tasks) {
        this.group = deployment.getTaskGroupLocation();
        this.executionId = deployment.getExecutionId();
        this.deployment = deployment;
        this.tasks = tasks;
    }

    long executionId() {
        return executionId;
    }

    synchronized boolean isTerminal() {
        return state.isEndState();
    }

    /** Starts the first deployment and reuses its result on repeated delivery. */
    synchronized TaskDeployState deploy() {
        if (state == ExecutionState.CREATED) {
            updateTaskState(ExecutionState.DEPLOYING);
        }
        return result;
    }

    /** Transitions a live attempt to CANCELING. Task completion supplies its terminal state. */
    synchronized void cancel() {
        if (state == ExecutionState.RUNNING || state == ExecutionState.DEPLOYING) {
            updateTaskState(ExecutionState.CANCELING);
        }
    }

    /**
     * Accepts one terminal callback and ignores repeated or intermediate states.
     *
     * @param terminal outcome reported by the local task service
     * @return whether the parent must receive this transition
     */
    synchronized boolean complete(ExecutionState terminal) {
        if (!terminal.isEndState() || state.isEndState()) {
            return false;
        }
        updateTaskState(terminal);
        return true;
    }

    private void updateTaskState(ExecutionState target) {
        if (state == target || state.isEndState()) {
            return;
        }
        state = target;
        stateProcess();
    }

    /**
     * Executes the action for the current physical attempt. Deployment failure releases the
     * immutable input and records FAILED. Scheduling another attempt remains the master's
     * responsibility.
     */
    private void stateProcess() {
        switch (state) {
            case DEPLOYING:
                try {
                    result = tasks.deployTask(deployment);
                } catch (RuntimeException failure) {
                    result = TaskDeployState.failed(failure);
                } finally {
                    deployment = null;
                }
                if (result.isSuccess()) {
                    updateTaskState(ExecutionState.RUNNING);
                } else {
                    updateTaskState(ExecutionState.FAILING);
                }
                break;
            case FAILING:
                updateTaskState(ExecutionState.FAILED);
                break;
            case CANCELING:
                // The attempt lock prevents terminal cleanup and replacement until the
                // cancellation is bound to the current local task group.
                tasks.cancelTaskGroup(group);
                break;
            case RUNNING:
            case FINISHED:
            case FAILED:
            case CANCELED:
                break;
            default:
                throw new IllegalStateException("Unexpected state " + state + " for " + group);
        }
    }
}
