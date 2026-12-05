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

package org.apache.seatunnel.engine.server.rpc.hazelcast;

import org.apache.seatunnel.engine.cluster.MemberEndpoint;
import org.apache.seatunnel.engine.cluster.hazelcast.HazelcastMemberEndpoints;
import org.apache.seatunnel.engine.server.execution.TaskLocation;

import com.hazelcast.cluster.Address;

import java.util.concurrent.ExecutionException;

/** Binary entry points used by 3.1.0 reader registrations and source tasks. */
public interface LegacyReaderRegistration {
    /** Registers a reader with the enumerator at the supplied member endpoint. */
    void registerReaderAt(TaskLocation reader, MemberEndpoint endpoint)
            throws InterruptedException, ExecutionException;

    /** Records the member endpoint for a reader task so later requests can be routed to it. */
    void addReaderEndpoint(TaskLocation task, MemberEndpoint endpoint);

    /** Resolves a registered reader's member using its task ID. */
    MemberEndpoint getReaderEndpoint(long taskId);

    /** Resolves a registered reader's member using its subtask index. */
    MemberEndpoint getReaderEndpointByIndex(int index);

    /** Accepts a reader registration sent with the 3.1 member address representation. */
    default void receivedReader(TaskLocation reader, Address address)
            throws InterruptedException, ExecutionException {
        registerReaderAt(reader, HazelcastMemberEndpoints.toEndpoint(address));
    }

    /** Records the reader location received in a released member message. */
    default void addTaskMemberMapping(TaskLocation task, Address address) {
        addReaderEndpoint(task, HazelcastMemberEndpoints.toEndpoint(address));
    }

    /** Returns the registered endpoint in the address representation expected by 3.1 callers. */
    default Address getTaskMemberAddress(long taskId) {
        return HazelcastMemberEndpoints.toAddress(getReaderEndpoint(taskId));
    }

    /** Looks up a reader by subtask index and returns its released member address. */
    default Address getTaskMemberAddressByIndex(int index) {
        return HazelcastMemberEndpoints.toAddress(getReaderEndpointByIndex(index));
    }
}
