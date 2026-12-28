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

package org.apache.seatunnel.engine.cluster.identity;

/**
 * Generates identifiers that are unique across the whole cluster.
 *
 * <p>Job, checkpoint and task identifiers are allocated here so that business code does not depend
 * on the identifier generator of a particular control plane. The quorum control plane serves these
 * ids from blocks allocated by the coordinator; the Hazelcast control plane keeps using the flake
 * id generator it used before.
 */
public interface EngineIdGenerator {

    /**
     * Returns the next cluster-unique identifier.
     *
     * @return next identifier
     */
    long newId();
}
