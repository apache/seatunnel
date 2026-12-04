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

import org.apache.seatunnel.engine.server.common.statestore.IterableStateStore;

import java.util.function.BiFunction;

/**
 * Store for the reference counters of shared connector jars.
 *
 * <p>Every stored jar keeps a counter of the jobs and members that still need it. The cleanup task
 * scans the store and deletes a jar once its counter drops to zero.
 *
 * @param <K> connector jar identifier type
 * @param <V> reference-count record type
 */
public interface ConnectorJarRefCountStore<K, V> extends IterableStateStore<K, V> {

    /**
     * Atomically computes a new counter value from the current one.
     *
     * <p>Reference counters are decremented when a job finishes, and the update must not lose an
     * increment performed by another member at the same time. The function receives null when the
     * key is absent and a null result removes the entry. A backend can reevaluate the function
     * under contention; it should not delete the physical jar or perform other external actions.
     *
     * @param key connector jar identifier
     * @param remappingFunction function receiving the identifier and the current counter
     * @return the new counter, or {@code null} if the entry was removed
     */
    V compute(K key, BiFunction<K, V, V> remappingFunction);
}
