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

package org.apache.seatunnel.engine.server.task.operation;

import org.apache.seatunnel.engine.server.SeaTunnelServer;
import org.apache.seatunnel.engine.server.execution.TaskLocation;

import com.hazelcast.nio.serialization.IdentifiedDataSerializable;

/** A call addressed to a specific task. The service selects local execution or forwarding. */
public abstract class WorkerTaskOperation extends TracingOperation
        implements IdentifiedDataSerializable {

    /** Returns the recipient from the operation payload, which may also identify a sender. */
    public abstract TaskLocation getTargetTaskLocation();

    @Override
    protected final void dispatch() throws Exception {
        SeaTunnelServer server = getService();
        server.getTaskExecutionService().executeOperation(this);
    }

    @Override
    public String getServiceName() {
        return SeaTunnelServer.SERVICE_NAME;
    }
}
