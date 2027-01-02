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

package org.apache.seatunnel.resource.process.lease;

import org.apache.seatunnel.engine.common.utils.concurrent.CompletableFuture;
import org.apache.seatunnel.engine.server.master.ownership.OwnershipClaim;

import java.util.Collection;
import java.util.HashSet;
import java.util.Map;
import java.util.Set;

/** Independent result and deadline for one caller in a shared ownership query. */
final class OwnershipRequest {
    final Set<OwnershipClaim> requested;
    final CompletableFuture<Map<OwnershipClaim, Byte>> future = new CompletableFuture<>();

    OwnershipRequest(Collection<OwnershipClaim> requested) {
        this.requested = new HashSet<>(requested);
    }
}
