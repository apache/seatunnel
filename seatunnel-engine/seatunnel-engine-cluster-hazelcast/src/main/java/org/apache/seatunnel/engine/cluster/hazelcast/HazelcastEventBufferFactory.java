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

package org.apache.seatunnel.engine.cluster.hazelcast;

import org.apache.seatunnel.engine.cluster.event.EventBuffer;
import org.apache.seatunnel.engine.cluster.event.EventBufferFactory;

import com.hazelcast.core.HazelcastInstance;

import java.util.Objects;

/**
 * Creates event buffers backed by Hazelcast ring buffers.
 *
 * <p>This is the Hazelcast control plane's factory: it keeps the ring buffer configuration the
 * engine used before the abstraction was introduced.
 */
public class HazelcastEventBufferFactory implements EventBufferFactory {

    private final HazelcastInstance instance;

    /**
     * Creates a factory over one Hazelcast member.
     *
     * @param instance member that hosts the ring buffers
     */
    public HazelcastEventBufferFactory(HazelcastInstance instance) {
        this.instance = Objects.requireNonNull(instance, "instance");
    }

    @Override
    public <T> EventBuffer<T> create(String name, int capacity) {
        return HazelcastEventBuffer.create(instance, name, capacity);
    }
}
