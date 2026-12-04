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

package org.apache.seatunnel.engine.server;

/**
 * A running engine member owned by its launcher. Access its engine service to run an application
 * job or register cluster listeners. Close the handle when the owning deployment releases the
 * member.
 */
public final class RunningSeaTunnelServer implements AutoCloseable {
    private final SeaTunnelServer server;
    private final Runnable shutdown;

    RunningSeaTunnelServer(SeaTunnelServer server, Runnable shutdown) {
        this.server = server;
        this.shutdown = shutdown;
    }

    /** Returns this member's engine service. Its lifecycle is bound to this handle. */
    public SeaTunnelServer getServer() {
        return server;
    }

    /** Shuts down this member and its engine services. */
    @Override
    public void close() {
        shutdown.run();
    }
}
