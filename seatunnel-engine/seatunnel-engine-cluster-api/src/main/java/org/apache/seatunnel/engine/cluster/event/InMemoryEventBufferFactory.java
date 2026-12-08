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

package org.apache.seatunnel.engine.cluster.event;

import org.apache.seatunnel.api.annotation.Experimental;

import java.util.Map;
import java.util.Objects;
import java.util.concurrent.ConcurrentHashMap;

/**
 * Creates in-memory event buffers shared by name within one process.
 *
 * <p>This is the quorum control plane's factory. Two calls with the same name return the same
 * buffer, so a handler re-registered during recovery keeps reading the events the coordinator
 * already produced.
 */
@Experimental
public final class InMemoryEventBufferFactory implements EventBufferFactory {

    private final Map<String, EventBuffer<?>> buffers = new ConcurrentHashMap<>();

    @Override
    @SuppressWarnings("unchecked")
    public <T> EventBuffer<T> create(String name, int capacity) {
        Objects.requireNonNull(name, "name");
        return (EventBuffer<T>)
                buffers.computeIfAbsent(name, key -> new InMemoryEventBuffer<>(capacity));
    }
}
