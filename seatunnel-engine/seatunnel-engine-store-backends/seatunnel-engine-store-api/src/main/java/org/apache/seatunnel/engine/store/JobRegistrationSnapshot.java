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

package org.apache.seatunnel.engine.store;

/** The accepted deployment and its original submission time, retained for coordinator recovery. */
public final class JobRegistrationSnapshot implements JobRegistration {
    private final Long initializationTimestamp;
    private final byte[] deployment;

    /**
     * Creates a registration from the engine payload. The caller transfers ownership of its bytes.
     */
    public JobRegistrationSnapshot(Long initializationTimestamp, byte[] deployment) {
        this.initializationTimestamp = initializationTimestamp;
        this.deployment = deployment;
    }

    @Override
    public Long getInitializationTimestamp() {
        return initializationTimestamp;
    }

    @Override
    public byte[] deploymentBytes() {
        return deployment;
    }
}
