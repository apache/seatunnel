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

package org.apache.seatunnel.engine.server.common.statestore.connectorjar;

import org.apache.seatunnel.engine.core.job.ConnectorJarIdentifier;
import org.apache.seatunnel.engine.core.job.RefCount;
import org.apache.seatunnel.engine.server.common.statestore.IterableStateStore;

import java.util.function.BiFunction;

/**
 * Store for the reference counters of shared connector jars.
 *
 * <p>Every stored jar keeps a counter of the jobs and members that still need it. The cleanup task
 * scans the store and deletes a jar once its counter drops to zero.
 */
public interface ConnectorJarRefCountStore
        extends IterableStateStore<ConnectorJarIdentifier, RefCount> {

    /**
     * Atomically computes a new counter value from the current one.
     *
     * <p>Reference counters are decremented when a job finishes, and the update must not lose an
     * increment performed by another member at the same time.
     *
     * @param key connector jar identifier
     * @param remappingFunction function receiving the identifier and the current counter
     * @return the new counter, or {@code null} if the entry was removed
     */
    RefCount compute(
            ConnectorJarIdentifier key,
            BiFunction<ConnectorJarIdentifier, RefCount, RefCount> remappingFunction);
}
