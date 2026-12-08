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

package org.apache.seatunnel.engine.client.deployment;

import org.apache.seatunnel.engine.client.EngineClient;
import org.apache.seatunnel.engine.client.SeaTunnelClient;

import java.util.function.Supplier;

/** Creates Engine clients on demand without sharing their lifecycle with the descriptor. */
@FunctionalInterface
public interface SeatunnelClientProvider extends Supplier<EngineClient> {
    /** Opens the client supplied by this deployment platform. */
    @Override
    default EngineClient get() {
        return getClusterClient();
    }

    /** Creates a new client that the caller must close after use. */
    SeaTunnelClient getClusterClient();
}
