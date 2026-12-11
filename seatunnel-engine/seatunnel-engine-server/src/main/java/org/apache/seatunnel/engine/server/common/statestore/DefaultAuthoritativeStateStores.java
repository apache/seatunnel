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

package org.apache.seatunnel.engine.server.common.statestore;

import org.apache.seatunnel.engine.server.common.statestore.counter.CounterStateStore;
import org.apache.seatunnel.engine.server.common.statestore.jar.ConnectorJarRefCountStateStore;

import java.util.Objects;

/** Default immutable implementation of {@link AuthoritativeStateStores}. */
public class DefaultAuthoritativeStateStores implements AuthoritativeStateStores {

    private final CounterStateStore<String> checkpointCounterStore;
    private final CounterStateStore<String> errorHandlerCounterStore;
    private final ConnectorJarRefCountStateStore connectorJarRefCountStore;

    public DefaultAuthoritativeStateStores(
            CounterStateStore<String> checkpointCounterStore,
            CounterStateStore<String> errorHandlerCounterStore,
            ConnectorJarRefCountStateStore connectorJarRefCountStore) {
        this.checkpointCounterStore =
                Objects.requireNonNull(checkpointCounterStore, "checkpointCounterStore");
        this.errorHandlerCounterStore =
                Objects.requireNonNull(errorHandlerCounterStore, "errorHandlerCounterStore");
        this.connectorJarRefCountStore =
                Objects.requireNonNull(connectorJarRefCountStore, "connectorJarRefCountStore");
    }

    @Override
    public CounterStateStore<String> checkpointCounterStore() {
        return checkpointCounterStore;
    }

    @Override
    public CounterStateStore<String> errorHandlerCounterStore() {
        return errorHandlerCounterStore;
    }

    @Override
    public ConnectorJarRefCountStateStore connectorJarRefCountStore() {
        return connectorJarRefCountStore;
    }
}
