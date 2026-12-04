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

package org.apache.seatunnel.engine.config.hazelcast;

import org.apache.seatunnel.engine.common.config.BackendOptions;

/** The built-in cluster and distributed store used by 3.1 deployments. */
public final class HazelcastBackendOptions implements BackendOptions {
    @Override
    public String identifier() {
        return "hazelcast";
    }

    @Override
    public boolean supports(Role role) {
        return role == Role.CLUSTER || role == Role.STORE;
    }

    @Override
    public boolean isDefault(Role role) {
        return supports(role);
    }
}
