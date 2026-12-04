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

import org.apache.seatunnel.engine.cluster.identity.EngineIdGenerator;

import com.hazelcast.core.HazelcastInstance;
import com.hazelcast.flakeidgen.FlakeIdGenerator;

import java.util.Objects;

/**
 * {@link EngineIdGenerator} backed by a Hazelcast flake id generator.
 *
 * <p>The generator keeps the name and the id layout used before the abstraction, so the ids handed
 * to jobs and checkpoints are unchanged while the Hazelcast control plane is selected.
 */
public class HazelcastEngineIdGenerator implements EngineIdGenerator {

    /** Name of the cluster-wide flake id generator used for engine ids. */
    public static final String GENERATOR_NAME = "SeaTunnelIdGenerator";

    private final FlakeIdGenerator flakeIdGenerator;

    public HazelcastEngineIdGenerator(FlakeIdGenerator flakeIdGenerator) {
        this.flakeIdGenerator = Objects.requireNonNull(flakeIdGenerator, "flakeIdGenerator");
    }

    public HazelcastEngineIdGenerator(HazelcastInstance hazelcastInstance) {
        this(hazelcastInstance.getFlakeIdGenerator(GENERATOR_NAME));
    }

    @Override
    public long newId() {
        return flakeIdGenerator.newId();
    }
}
