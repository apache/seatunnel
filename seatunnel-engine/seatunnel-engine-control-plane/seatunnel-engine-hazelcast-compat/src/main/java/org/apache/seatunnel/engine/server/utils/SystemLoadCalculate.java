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

package org.apache.seatunnel.engine.server.utils;

import org.apache.seatunnel.engine.server.resourcemanager.worker.WorkerProfile;

import com.hazelcast.cluster.Address;

/** SeaTunnel 3.1 load calculator for caller-provided Hazelcast-address assignment maps. */
public class SystemLoadCalculate extends WorkerLoadScoring<Address> {
    public SystemLoadCalculate() {
        super(worker -> WorkerProfile.forWire(worker).getAddress());
    }

    public double calculate(
            org.apache.seatunnel.shade.com.google.common.collect.EvictingQueue<
                            org.apache.seatunnel.engine.server.resourcemanager.resource
                                    .SystemLoadInfo>
                    history,
            WorkerProfile worker,
            java.util.Map<
                            Address,
                            org.apache.seatunnel.engine.server.resourcemanager.resource
                                    .SlotAssignedProfile>
                    slots) {
        return super.calculate(history, worker, slots);
    }

    public double calculateComprehensiveResourceAvailability(
            double availability,
            WorkerProfile worker,
            java.util.Map<
                            Address,
                            org.apache.seatunnel.engine.server.resourcemanager.resource
                                    .SlotAssignedProfile>
                    slots) {
        return super.calculateComprehensiveResourceAvailability(availability, worker, slots);
    }

    public double balanceFactor(
            WorkerProfile worker,
            java.util.Map<
                            Address,
                            org.apache.seatunnel.engine.server.resourcemanager.resource
                                    .SlotAssignedProfile>
                    slots) {
        return super.balanceFactor(worker, slots);
    }

    public double balanceFactor(WorkerProfile worker, Integer assigned) {
        return super.balanceFactor(worker, assigned);
    }
}
