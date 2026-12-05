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

package org.apache.seatunnel.engine.cluster;

/**
 * Allocates identities shared by job submission and task-group deployment in one Zeta cluster.
 *
 * <p>A member and a client of that cluster must use the same allocation domain. Callers may
 * allocate concurrently and must treat the returned values as opaque. Allocation order does not
 * describe job submission or execution order.
 */
@FunctionalInterface
public interface ClusterIdGenerator {
    /**
     * Allocates one cluster-wide ID.
     *
     * @return an ID from the connected cluster's allocation domain
     */
    long newId();
}
