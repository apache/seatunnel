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

package org.apache.seatunnel.engine.store.hazelcast;

import org.apache.seatunnel.engine.store.LocalStoreStatistics;

import com.hazelcast.core.HazelcastInstance;
import com.hazelcast.core.HazelcastInstanceNotActiveException;
import com.hazelcast.map.LocalMapStats;

import java.util.Optional;
import java.util.OptionalLong;

/** Reads physical partition and heap measurements directly from the local Hazelcast member. */
public final class HazelcastStoreDiagnostics {
    private HazelcastStoreDiagnostics() {}

    public static Optional<LocalStoreStatistics> read(HazelcastInstance member, String storeName) {
        try {
            LocalMapStats stats = member.getMap(storeName).getLocalMapStats();
            return Optional.of(
                    new LocalStoreStatistics(
                            HazelcastStoreFactory.IDENTIFIER,
                            stats.getOwnedEntryCount(),
                            OptionalLong.of(stats.getBackupEntryCount()),
                            OptionalLong.of(stats.getHeapCost())));
        } catch (HazelcastInstanceNotActiveException inactive) {
            return Optional.empty();
        }
    }
}
