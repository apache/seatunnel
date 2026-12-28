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

package org.apache.seatunnel.engine.server.resourcemanager.dedicated.process;

import org.apache.seatunnel.api.annotation.Experimental;

import java.util.Objects;

/**
 * One child worker process as the agent knows it.
 *
 * <p>Agents report this list on every heartbeat, including processes launched before the agent
 * restarted, so a new coordinator can claim what already exists instead of launching a duplicate.
 */
@Experimental
public final class WorkerProcessInfo {

    /** Lifecycle of a child process from the agent's point of view. */
    public enum State {
        /** The process was started but has not registered with the engine yet. */
        LAUNCHING,
        /** The process is alive. */
        RUNNING,
        /** The process has exited and is waiting to be reaped. */
        EXITED
    }

    private final String resourceId;
    private final long ownerJobId;
    private final long pid;
    private final State state;

    public WorkerProcessInfo(String resourceId, long ownerJobId, long pid, State state) {
        this.resourceId = Objects.requireNonNull(resourceId, "resourceId");
        this.ownerJobId = ownerJobId;
        this.pid = pid;
        this.state = Objects.requireNonNull(state, "state");
    }

    public String getResourceId() {
        return resourceId;
    }

    public long getOwnerJobId() {
        return ownerJobId;
    }

    public long getPid() {
        return pid;
    }

    public State getState() {
        return state;
    }

    @Override
    public boolean equals(Object other) {
        if (this == other) {
            return true;
        }
        if (!(other instanceof WorkerProcessInfo)) {
            return false;
        }
        WorkerProcessInfo that = (WorkerProcessInfo) other;
        return ownerJobId == that.ownerJobId
                && pid == that.pid
                && resourceId.equals(that.resourceId)
                && state == that.state;
    }

    @Override
    public int hashCode() {
        return Objects.hash(resourceId, ownerJobId, pid, state);
    }

    @Override
    public String toString() {
        return "WorkerProcess("
                + resourceId
                + ", job="
                + ownerJobId
                + ", pid="
                + pid
                + ", "
                + state
                + ")";
    }
}
