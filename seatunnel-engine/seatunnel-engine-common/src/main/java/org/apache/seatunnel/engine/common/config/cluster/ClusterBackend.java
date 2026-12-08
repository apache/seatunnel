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

package org.apache.seatunnel.engine.common.config.cluster;

import org.apache.seatunnel.engine.common.runtime.ControlPlaneCapabilities;

import java.util.Locale;

/**
 * Control plane selected by {@code seatunnel.engine.cluster.backend}.
 *
 * <p>The value is the single switch between the existing Hazelcast control plane and the embedded
 * quorum control plane. Engine business code does not read it; it reads the capabilities the
 * selected backend declares.
 */
public enum ClusterBackend {
    /** The existing Hazelcast control plane, behaviour-compatible with previous releases. */
    HAZELCAST("hazelcast", ControlPlaneCapabilities.HAZELCAST),
    /** The embedded Ratis control plane with gRPC transport. */
    RAFT("raft", ControlPlaneCapabilities.RAFT);

    private final String id;
    private final ControlPlaneCapabilities capabilities;

    ClusterBackend(String id, ControlPlaneCapabilities capabilities) {
        this.id = id;
        this.capabilities = capabilities;
    }

    /** @return value used in {@code seatunnel.yaml} */
    public String id() {
        return id;
    }

    /** @return capabilities this backend provides */
    public ControlPlaneCapabilities capabilities() {
        return capabilities;
    }

    /**
     * Resolves a configured backend name.
     *
     * @param value configured value
     * @return the backend
     * @throws IllegalArgumentException when the value is not a known backend
     */
    public static ClusterBackend fromString(String value) {
        if (value != null) {
            String normalized = value.trim().toLowerCase(Locale.ROOT);
            for (ClusterBackend backend : values()) {
                if (backend.id.equals(normalized)) {
                    return backend;
                }
            }
        }
        throw new IllegalArgumentException(
                "Unknown cluster backend '"
                        + value
                        + "'; supported values are 'hazelcast' and 'raft'");
    }
}
