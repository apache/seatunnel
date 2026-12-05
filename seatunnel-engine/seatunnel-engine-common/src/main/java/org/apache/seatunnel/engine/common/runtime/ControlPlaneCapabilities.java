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

package org.apache.seatunnel.engine.common.runtime;

/**
 * Capabilities of the selected cluster control plane.
 *
 * <p>Engine business code must not branch on the control-plane type. When a feature needs a
 * guarantee that only some control planes provide, it declares the requirement through this
 * capability contract instead. Each control-plane implementation supplies its own values.
 *
 * <p>The constants here describe the two implementations defined by the 5.0.0 design. The Hazelcast
 * control plane stays behaviour-compatible with previous releases, so it has neither fencing nor
 * metadata persistence; the Raft control plane provides both and can launch workers for a single
 * job.
 */
public interface ControlPlaneCapabilities {

    /** The existing Hazelcast-backed control plane. */
    ControlPlaneCapabilities HAZELCAST = of("hazelcast", false, false, false);

    /** The Raft-based control plane planned for the 5.0.0 release line. */
    ControlPlaneCapabilities RAFT = of("raft", true, true, true);

    /**
     * Whether the control plane can launch and fence workers that belong to one job.
     *
     * <p>Dedicated worker mode is unavailable when this is {@code false}.
     *
     * @return true when per-job worker provisioning is supported
     */
    boolean supportsDedicatedWorkers();

    /**
     * Whether instructions carry a monotonic generation that lets workers reject a stale
     * coordinator.
     *
     * @return true when coordinator fencing is enforced
     */
    boolean supportsFencing();

    /**
     * Whether authoritative cluster metadata survives a full cluster restart.
     *
     * @return true when metadata is persisted by the control plane
     */
    boolean persistsMetadata();

    /**
     * Human-readable control-plane name used in diagnostics.
     *
     * @return short name such as {@code hazelcast} or {@code raft}
     */
    String name();

    /**
     * Creates an immutable capability description.
     *
     * @param name short control-plane name
     * @param dedicatedWorkers whether per-job workers can be launched
     * @param fencing whether stale coordinators are fenced
     * @param metadataPersistence whether metadata is persistent
     * @return immutable capabilities
     */
    static ControlPlaneCapabilities of(
            String name, boolean dedicatedWorkers, boolean fencing, boolean metadataPersistence) {
        if (name == null || name.trim().isEmpty()) {
            throw new IllegalArgumentException("Control-plane name must not be empty");
        }
        final String controlPlaneName = name;
        return new ControlPlaneCapabilities() {
            @Override
            public boolean supportsDedicatedWorkers() {
                return dedicatedWorkers;
            }

            @Override
            public boolean supportsFencing() {
                return fencing;
            }

            @Override
            public boolean persistsMetadata() {
                return metadataPersistence;
            }

            @Override
            public String name() {
                return controlPlaneName;
            }

            @Override
            public String toString() {
                return controlPlaneName;
            }
        };
    }
}
