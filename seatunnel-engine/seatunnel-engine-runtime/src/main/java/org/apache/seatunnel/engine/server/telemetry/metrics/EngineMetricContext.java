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

package org.apache.seatunnel.engine.server.telemetry.metrics;

import org.apache.seatunnel.engine.common.exception.EngineOperationException;
import org.apache.seatunnel.engine.server.EngineMember;
import org.apache.seatunnel.engine.server.JobDispatcher;

/** Live node information used by engine Prometheus collectors during each scrape. */
public interface EngineMetricContext {
    /** Returns the local engine whose coordination role may change between scrapes. */
    EngineMember server();

    /**
     * Looks up the local coordinator for this scrape. Leadership may change after a readiness
     * check.
     *
     * @return the local coordinator
     * @throws EngineOperationException if this member loses leadership or the coordinator is
     *     starting
     */
    default JobDispatcher coordinator() {
        return server().getCoordinatorService();
    }

    /** Current leadership as observed by the cluster membership provider. */
    boolean isMaster();

    /** The cluster label exported in 3.1.0 dashboards. */
    String clusterName();

    /** Numeric local IP and service port in the historical metric label format. */
    String localAddress();
}
