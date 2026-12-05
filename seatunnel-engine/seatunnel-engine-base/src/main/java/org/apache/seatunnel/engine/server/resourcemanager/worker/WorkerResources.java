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

package org.apache.seatunnel.engine.server.resourcemanager.worker;

import org.apache.seatunnel.engine.cluster.MemberEndpoint;
import org.apache.seatunnel.engine.server.resourcemanager.resource.ResourceProfile;
import org.apache.seatunnel.engine.server.resourcemanager.resource.SlotAllocation;
import org.apache.seatunnel.engine.server.resourcemanager.resource.SystemLoadInfo;

import lombok.AccessLevel;
import lombok.EqualsAndHashCode;
import lombok.Getter;
import lombok.Setter;
import lombok.ToString;

import java.util.Map;

/**
 * A worker's advertised capacity and assigned and available slots. The equality ranks retain the
 * field order used by 3.1.0 worker keys.
 */
@Getter
@Setter
@ToString
@EqualsAndHashCode(onlyExplicitlyIncluded = true)
public class WorkerResources {
    @Getter(AccessLevel.NONE)
    @Setter(AccessLevel.PROTECTED)
    private MemberEndpoint endpoint;

    @EqualsAndHashCode.Include(rank = 6)
    protected ResourceProfile profile;

    @EqualsAndHashCode.Include(rank = 5)
    protected ResourceProfile unassignedResource;

    @EqualsAndHashCode.Include(rank = 8)
    protected boolean dynamicSlot;

    @EqualsAndHashCode.Include(rank = 4)
    protected SlotAllocation[] assignedSlots;

    @EqualsAndHashCode.Include(rank = 3)
    protected SlotAllocation[] unassignedSlots;

    @EqualsAndHashCode.Include(rank = 2)
    protected Map<String, String> attributes;

    @EqualsAndHashCode.Include(rank = 1)
    protected SystemLoadInfo systemLoadInfo;

    protected WorkerResources() {}

    public WorkerResources(MemberEndpoint endpoint) {
        this.endpoint = endpoint;
    }

    public MemberEndpoint endpoint() {
        return endpoint;
    }

    @EqualsAndHashCode.Include(rank = 7)
    private MemberEndpoint workerIdentity() {
        MemberEndpoint worker = endpoint();
        return worker == null ? null : worker.withoutIpv6Scope();
    }
}
