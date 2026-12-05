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

import org.apache.seatunnel.engine.common.config.BackendOptions;
import org.apache.seatunnel.engine.common.config.EngineConfig;

/** Configuration for the member-local checkpoint monitoring store. */
public final class RocksDbBackendOptions implements BackendOptions {
    static final String IDENTIFIER = "rocksdb";

    @Override
    public String identifier() {
        return IDENTIFIER;
    }

    @Override
    public boolean supports(Role role) {
        return role == Role.STORE;
    }

    @Override
    public void validate(EngineConfig configuration, Role role) {
        String directory = configuration.getRocksdbDir();
        if (directory == null || directory.trim().isEmpty()) {
            throw new IllegalArgumentException(
                    "seatunnel.engine.store.rocksdb-dir is required for the rocksdb backend");
        }
    }
}
