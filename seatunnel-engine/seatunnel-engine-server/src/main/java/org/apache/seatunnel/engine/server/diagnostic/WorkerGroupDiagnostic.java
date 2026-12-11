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

package org.apache.seatunnel.engine.server.diagnostic;

import lombok.AllArgsConstructor;
import lombok.Data;
import lombok.NoArgsConstructor;

import java.io.Serializable;
import java.util.ArrayList;
import java.util.List;

/**
 * Read-only projection of one worker group.
 *
 * <p>The slot counts add up the registered members and are for display only. A worker that belongs
 * to several groups is counted in each of them, so the counts of different groups must not be added
 * together, and a group does not reserve any of these slots.
 */
@Data
@NoArgsConstructor
@AllArgsConstructor
public class WorkerGroupDiagnostic implements Serializable {
    private static final long serialVersionUID = 1L;

    private String name;

    /** True for the built-in default group, whose members are not listed in the configuration. */
    private boolean builtIn;

    private int registeredMembers;

    /** For dynamic slots, the currently assigned plus unassigned slots of the members. */
    private int totalSlots;

    private int freeSlots;

    private List<WorkerGroupMemberDiagnostic> members = new ArrayList<>();
}
