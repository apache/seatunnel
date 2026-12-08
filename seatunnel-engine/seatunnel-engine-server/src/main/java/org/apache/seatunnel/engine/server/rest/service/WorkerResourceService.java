/*
 * Licensed to the Apache Software Foundation (ASF) under one or more
 * contributor license agreements.  See the NOTICE file distributed with
 * this work for additional information regarding copyright ownership.
 * The ASF licenses this file to You under the Apache License, Version 2.0
 * (the "License"); you may not use this file except in compliance with
 * the License.  You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package org.apache.seatunnel.engine.server.rest.service;

import org.apache.seatunnel.engine.common.exception.SeaTunnelEngineException;
import org.apache.seatunnel.engine.server.diagnostic.WorkerResourceSnapshot;
import org.apache.seatunnel.engine.server.rest.HazelcastRestNodeContext;
import org.apache.seatunnel.engine.server.rest.RestNodeContext;

import com.hazelcast.core.HazelcastInstanceNotActiveException;
import com.hazelcast.core.MemberLeftException;
import com.hazelcast.spi.exception.TargetDisconnectedException;
import com.hazelcast.spi.exception.TargetNotMemberException;
import com.hazelcast.spi.impl.NodeEngineImpl;

import java.util.Collections;

/** Resolves the worker resource snapshot locally on the master or forwards the read to it. */
public class WorkerResourceService extends BaseService {

    public WorkerResourceService(RestNodeContext nodeContext) {
        super(nodeContext);
    }

    /**
     * Creates the component on a Hazelcast member.
     *
     * @param nodeEngine node engine of the member
     */
    public WorkerResourceService(NodeEngineImpl nodeEngine) {
        this(HazelcastRestNodeContext.of(nodeEngine));
    }

    /** Returns the local master's snapshot or forwards the request to the current master. */
    public WorkerResourceSnapshot getWorkerResources() {
        try {
            return invokeWorkerResources();
        } catch (RuntimeException e) {
            if (isTransientMasterFailure(e)) {
                return unavailableSnapshot();
            }
            throw e;
        }
    }

    /** Hook for tests to supply the snapshot or the forwarding failure. */
    protected WorkerResourceSnapshot invokeWorkerResources() {
        return (WorkerResourceSnapshot) nodeContext.workerResources();
    }

    private WorkerResourceSnapshot unavailableSnapshot() {
        return new WorkerResourceSnapshot(
                false, System.currentTimeMillis(), Collections.emptyList());
    }

    /** Identifies failures caused by a master transition while the request is in flight. */
    private boolean isTransientMasterFailure(Throwable error) {
        Throwable current = error;
        while (current != null) {
            if (current instanceof TargetNotMemberException
                    || current instanceof TargetDisconnectedException
                    || current instanceof MemberLeftException
                    || current instanceof HazelcastInstanceNotActiveException
                    || current instanceof SeaTunnelEngineException) {
                return true;
            }
            current = current.getCause();
        }
        return false;
    }
}
