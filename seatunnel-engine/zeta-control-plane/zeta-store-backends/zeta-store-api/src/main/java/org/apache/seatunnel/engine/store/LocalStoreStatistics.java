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

import java.util.Objects;
import java.util.OptionalLong;

/**
 * A member-local snapshot for one physical store. Unsupported measurements are absent. For
 * instance, disk usage in an embedded database does not measure JVM heap occupied by a map.
 */
public final class LocalStoreStatistics {
    private final String backend;
    private final long ownedEntries;
    private final OptionalLong backupEntries;
    private final OptionalLong heapCostBytes;

    /**
     * @param backend identifier of the backend that supplied the measurements
     * @param ownedEntries entries physically owned by this member
     * @param backupEntries observed backup entries, or empty when unsupported
     * @param heapCostBytes measured local heap cost, or empty when unsupported
     */
    public LocalStoreStatistics(
            String backend,
            long ownedEntries,
            OptionalLong backupEntries,
            OptionalLong heapCostBytes) {
        this.backend = Objects.requireNonNull(backend, "backend");
        this.ownedEntries = ownedEntries;
        this.backupEntries = Objects.requireNonNull(backupEntries, "backupEntries");
        this.heapCostBytes = Objects.requireNonNull(heapCostBytes, "heapCostBytes");
    }

    /** @return identifier of the reporting backend */
    public String getBackend() {
        return backend;
    }

    /** @return number of owned entries observed locally */
    public long getOwnedEntries() {
        return ownedEntries;
    }

    /** @return local backup-entry count when supported */
    public OptionalLong getBackupEntries() {
        return backupEntries;
    }

    /** @return local heap usage in bytes when supported */
    public OptionalLong getHeapCostBytes() {
        return heapCostBytes;
    }
}
