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

package org.apache.seatunnel.resource.process.config;

import org.apache.seatunnel.api.options.EnvCommonOptions;
import org.apache.seatunnel.engine.common.config.EngineConfig;

import java.util.Map;

/** Resolves the requested heap once per job on the worker that will host the executor. */
public final class JobHeap {
    private JobHeap() {}

    /** Rejects invalid and excessive per-job requests before any process is created. */
    public static int resolve(EngineConfig config, Map<String, Object> options) {
        String key = EnvCommonOptions.JOB_PROCESS_HEAP_MB.key();
        if (!options.containsKey(key)) {
            return config.getJobProcessHeapMb();
        }
        int requested;
        try {
            requested = Integer.parseInt(String.valueOf(options.get(key)));
        } catch (NumberFormatException invalid) {
            throw new IllegalArgumentException(key + " must be an integer in MiB", invalid);
        }
        int limit = config.jobProcessHeapLimitMb();
        if (requested <= 0 || requested > limit) {
            throw new IllegalArgumentException(
                    key
                            + " must be between 1 and "
                            + limit
                            + " MiB on this worker, got "
                            + requested);
        }
        return requested;
    }
}
