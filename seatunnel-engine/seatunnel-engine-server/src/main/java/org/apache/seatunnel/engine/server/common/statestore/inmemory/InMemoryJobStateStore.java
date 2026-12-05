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
import org.apache.seatunnel.engine.server.common.statestore.jobstate.JobStateStore;

import java.util.HashSet;
import java.util.Set;
import java.util.function.BiFunction;

/**
 * Running job, pipeline and task state held in process memory.
 *
 * <p>{@code compute} runs atomically on the backing map, so concurrent checkpoint progress updates
 * keep the same guarantee the Hazelcast map gives.
 */
@Experimental
public class InMemoryJobStateStore extends InMemoryStateStore<Object, Object>
        implements JobStateStore {

    @Override
    public Object compute(Object key, BiFunction<Object, Object, Object> remappingFunction) {
        return values.compute(key, remappingFunction);
    }

    @Override
    public Set<Object> keys() {
        return new HashSet<>(values.keySet());
    }
}
