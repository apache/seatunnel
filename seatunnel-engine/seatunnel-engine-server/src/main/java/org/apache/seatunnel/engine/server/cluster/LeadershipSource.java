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

package org.apache.seatunnel.engine.server.cluster;

import org.apache.seatunnel.api.annotation.Experimental;

/**
 * Answers whether this node currently serves as the coordinator.
 *
 * <p>Business code asks this question instead of comparing against a specific control plane's
 * master address, so the answer can come from Hazelcast today and from a quorum election later
 * without changing the call sites. A source must answer for the job of the caller, not block
 * indefinitely: a node that cannot determine leadership reports false rather than hanging a
 * scheduling thread.
 */
@Experimental
public interface LeadershipSource {

    /** @return true when this node is the ready coordinator */
    boolean isLeader();
}
