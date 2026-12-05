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

package org.apache.seatunnel.engine.server.rest.service;

import org.apache.seatunnel.engine.common.config.server.HttpConfig;
import org.apache.seatunnel.engine.core.job.ExecutionAddress;

import java.util.concurrent.ExecutionException;

/** Discovers HTTP listeners on current cluster members, including dynamically allocated ports. */
public interface HttpMemberDirectory {
    /** Returns the HTTP settings used by this member. */
    HttpConfig localConfig();

    /** Returns the local member's host and the port bound by its HTTP service. */
    ExecutionAddress localHttpAddress();

    /** Returns member transport addresses suitable for resolving their HTTP ports. */
    Iterable<ExecutionAddress> members();

    /**
     * Resolves the HTTP port independently of the member's cluster transport port.
     *
     * @param member cluster transport endpoint obtained from the membership view
     * @return the HTTP port advertised by that member
     * @throws InterruptedException if the caller is interrupted while waiting
     * @throws ExecutionException if the remote lookup fails, including when the member has left
     */
    int httpPort(ExecutionAddress member) throws InterruptedException, ExecutionException;
}
