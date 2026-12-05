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

package org.apache.seatunnel.engine.store.rocksdb;

import org.apache.seatunnel.api.annotation.Experimental;
import org.apache.seatunnel.engine.store.EngineStateStores;
import org.apache.seatunnel.engine.store.MemberStateStoreProvider;

import java.nio.file.Path;
import java.time.Clock;

/**
 * Experimental coordinator-owned store for an independent cluster. Each candidate must mount the
 * same durable directory with exclusive file locking and synchronous writes. Followers address
 * shared state through the coordinator. Opening a follower handle does not acquire a filesystem
 * lock.
 */
@Experimental
public final class RocksDbMemberStateStoreProvider implements MemberStateStoreProvider {
    private final Clock clock;

    public RocksDbMemberStateStoreProvider() {
        this(Clock.systemUTC());
    }

    RocksDbMemberStateStoreProvider(Clock clock) {
        this.clock = clock;
    }

    @Override
    public String identifier() {
        return RocksDbBackendOptions.IDENTIFIER;
    }

    @Override
    public <J, P, S, D> EngineStateStores<J, P, S, D> open(Context<J, P, S, D> context) {
        Path path = RocksDbBackendOptions.controlDirectory(context.getOptions());
        RocksDbControlDatabase database =
                new RocksDbControlDatabase(path, context.getLocalCoordinator());
        try {
            return new RocksDbMemberStateStores<>(database, context, clock);
        } catch (RuntimeException | Error failure) {
            database.close();
            throw failure;
        }
    }
}
