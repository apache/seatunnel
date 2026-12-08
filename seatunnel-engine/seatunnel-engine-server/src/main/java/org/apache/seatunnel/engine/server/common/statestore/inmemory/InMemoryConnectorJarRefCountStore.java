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

package org.apache.seatunnel.engine.server.common.statestore.inmemory;

import org.apache.seatunnel.api.annotation.Experimental;
import org.apache.seatunnel.engine.core.job.ConnectorJarIdentifier;
import org.apache.seatunnel.engine.core.job.RefCount;
import org.apache.seatunnel.engine.server.common.statestore.connectorjar.ConnectorJarRefCountStore;

import java.util.function.BiFunction;

/**
 * Connector jar reference counters held in process memory.
 *
 * <p>The counter update is an atomic map compute, so decrements from finishing jobs cannot lose an
 * increment from another member.
 */
@Experimental
public class InMemoryConnectorJarRefCountStore
        extends InMemoryStateStore<ConnectorJarIdentifier, RefCount>
        implements ConnectorJarRefCountStore {

    @Override
    public RefCount compute(
            ConnectorJarIdentifier key,
            BiFunction<ConnectorJarIdentifier, RefCount, RefCount> remappingFunction) {
        return values.compute(key, remappingFunction);
    }
}
