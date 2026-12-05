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

package org.apache.seatunnel.engine.server.application;

import org.apache.seatunnel.engine.common.config.spec.ApplicationSpecification;
import org.apache.seatunnel.engine.server.EngineMember;
import org.apache.seatunnel.engine.server.SeaTunnelServer;

/** Compatibility entry point for applications launched with the 3.1 engine distribution. */
public final class ApplicationJobRunner {
    private final MemberApplicationRunner runner;

    public ApplicationJobRunner(SeaTunnelServer server, ApplicationSpecification specification) {
        this((EngineMember) server, specification);
    }

    public ApplicationJobRunner(EngineMember server, ApplicationSpecification specification) {
        runner = new MemberApplicationRunner(server, specification);
    }

    public void run() throws Exception {
        runner.run();
    }
}
