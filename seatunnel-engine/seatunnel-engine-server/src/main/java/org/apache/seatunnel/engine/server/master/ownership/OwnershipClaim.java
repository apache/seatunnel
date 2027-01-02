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

package org.apache.seatunnel.engine.server.master.ownership;

import org.apache.seatunnel.engine.server.execution.TaskGroupLocation;

import lombok.Value;

/**
 * One execution and its permission on a grant. All four fields participate in batch deduplication.
 * A finished execution may receive checkpoint callbacks but cannot authorize a deployment.
 */
@Value
public class OwnershipClaim {
    TaskGroupLocation location;
    String sequence;
    long executionId;
    boolean retained;

    public OwnershipClaim forCallback() {
        return retained ? this : new OwnershipClaim(location, sequence, executionId, true);
    }
}
