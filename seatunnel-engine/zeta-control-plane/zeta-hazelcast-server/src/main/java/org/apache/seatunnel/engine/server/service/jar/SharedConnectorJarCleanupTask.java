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

package org.apache.seatunnel.engine.server.service.jar;

import org.apache.seatunnel.engine.core.job.ConnectorJarIdentifier;
import org.apache.seatunnel.engine.core.job.RefCount;
import org.apache.seatunnel.engine.store.ConnectorJarRefCountStore;
import org.apache.seatunnel.engine.store.hazelcast.HazelcastConnectorJarRefCountStore;

import com.hazelcast.map.IMap;

import java.util.TimerTask;
import java.util.function.Consumer;

import static java.util.Objects.requireNonNull;

/*
Cleanup task for shared connector jar package.
 */
public class SharedConnectorJarCleanupTask extends TimerTask {

    private final Consumer<ConnectorJarIdentifier> cleanupCallback;

    private final ConnectorJarRefCountStore<ConnectorJarIdentifier> connectorJarRefCounters;

    /** Original 3.1 constructor for integrations which supply the distributed counter map. */
    public SharedConnectorJarCleanupTask(
            Consumer<ConnectorJarIdentifier> callback, IMap<ConnectorJarIdentifier, RefCount> map) {
        this(
                callback,
                new HazelcastConnectorJarRefCountStore<>(
                        map, RefCount::getReferences, RefCount::new));
    }

    public SharedConnectorJarCleanupTask(
            Consumer<ConnectorJarIdentifier> cleanupCallback,
            ConnectorJarRefCountStore<ConnectorJarIdentifier> connectorJarRefCounters) {
        this.cleanupCallback = requireNonNull(cleanupCallback);
        this.connectorJarRefCounters = requireNonNull(connectorJarRefCounters);
    }

    /** Cleans up connectorJars which are not referenced anymore. */
    @Override
    public void run() {
        connectorJarRefCounters.unusedKeys().forEach(cleanupCallback);
    }
}
