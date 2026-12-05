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
import org.apache.seatunnel.engine.config.BackendOptions;

import java.nio.file.Path;
import java.nio.file.Paths;
import java.util.Map;

/**
 * RocksDB settings for the complete control database and the optional member-local monitoring
 * views.
 */
@Experimental
public final class RocksDbBackendOptions implements BackendOptions {
    static final String IDENTIFIER = "rocksdb";

    private static final String CONTROL_PATH = "rocksdb.control-state-path";

    /** Every coordinator candidate must mount the same lockable, durable POSIX directory. */
    static Path controlDirectory(Map<String, String> options) {
        String location = options.get(CONTROL_PATH);
        if (location == null || location.trim().isEmpty()) {
            throw new IllegalArgumentException(
                    "Configure " + CONTROL_PATH + " with the shared control-state directory");
        }
        Path path = Paths.get(location);
        if (!path.isAbsolute()) {
            throw new IllegalArgumentException(
                    CONTROL_PATH + " requires an absolute filesystem path");
        }
        return path;
    }

    @Override
    public String identifier() {
        return IDENTIFIER;
    }

    @Override
    public boolean supports(Role role) {
        return role == Role.STORE;
    }
}
