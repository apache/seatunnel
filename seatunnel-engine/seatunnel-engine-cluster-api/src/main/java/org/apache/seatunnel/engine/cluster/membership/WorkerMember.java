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

package org.apache.seatunnel.engine.cluster.membership;

import org.apache.seatunnel.api.annotation.Experimental;

import java.util.Objects;

/**
 * One worker known to the control plane.
 *
 * <p>{@code processInstanceId} identifies one worker process. A restart keeps the worker address
 * but gets a new instance id, which lets the coordinator replace the old process immediately
 * instead of waiting for its lease to expire.
 */
@Experimental
public final class WorkerMember {

    private final String workerId;
    private final String address;
    private final String processInstanceId;

    /**
     * Creates a worker member.
     *
     * @param workerId stable worker identity
     * @param address worker address used by the control plane
     * @param processInstanceId identity of the current worker process
     */
    public WorkerMember(String workerId, String address, String processInstanceId) {
        this.workerId = requireText(workerId, "workerId");
        this.address = requireText(address, "address");
        this.processInstanceId = requireText(processInstanceId, "processInstanceId");
    }

    /** @return stable worker identity */
    public String getWorkerId() {
        return workerId;
    }

    /** @return worker address used by the control plane */
    public String getAddress() {
        return address;
    }

    /** @return identity of the current worker process */
    public String getProcessInstanceId() {
        return processInstanceId;
    }

    @Override
    public boolean equals(Object other) {
        if (this == other) {
            return true;
        }
        if (!(other instanceof WorkerMember)) {
            return false;
        }
        WorkerMember that = (WorkerMember) other;
        return workerId.equals(that.workerId)
                && address.equals(that.address)
                && processInstanceId.equals(that.processInstanceId);
    }

    @Override
    public int hashCode() {
        return Objects.hash(workerId, address, processInstanceId);
    }

    @Override
    public String toString() {
        return workerId + "@" + address + "#" + processInstanceId;
    }

    private static String requireText(String value, String name) {
        if (value == null || value.trim().isEmpty()) {
            throw new IllegalArgumentException(name + " must not be empty");
        }
        return value;
    }
}
