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
    void registerReaderAt(TaskLocation reader, MemberEndpoint endpoint)
            throws InterruptedException, ExecutionException;

    void addReaderEndpoint(TaskLocation task, MemberEndpoint endpoint);

    MemberEndpoint getReaderEndpoint(long taskId);

    MemberEndpoint getReaderEndpointByIndex(int index);

    default void receivedReader(TaskLocation reader, Address address)
            throws InterruptedException, ExecutionException {
        registerReaderAt(reader, HazelcastMemberEndpoints.toEndpoint(address));
    }

    default void addTaskMemberMapping(TaskLocation task, Address address) {
        addReaderEndpoint(task, HazelcastMemberEndpoints.toEndpoint(address));
    }

    default Address getTaskMemberAddress(long taskId) {
        return HazelcastMemberEndpoints.toAddress(getReaderEndpoint(taskId));
    }

    default Address getTaskMemberAddressByIndex(int index) {
        return HazelcastMemberEndpoints.toAddress(getReaderEndpointByIndex(index));
    }
}
