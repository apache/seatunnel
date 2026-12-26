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

package org.apache.seatunnel.engine.common.config.server;

import lombok.Data;

import java.io.Serializable;

import static com.hazelcast.internal.util.Preconditions.checkPositive;

/** Cluster-level configuration for automatic parallelism inference in Zeta. */
@Data
public class ParallelismInferConfig implements Serializable {

    private static final long serialVersionUID = 1L;

    private boolean enabled =
            ServerConfigOptions.MasterServerConfigOptions.PARALLELISM_INFER_ENABLED.defaultValue();

    private int maxParallelism =
            ServerConfigOptions.MasterServerConfigOptions.PARALLELISM_INFER_MAX_PARALLELISM
                    .defaultValue();

    public void setMaxParallelism(int maxParallelism) {
        checkPositive(
                maxParallelism,
                ServerConfigOptions.MasterServerConfigOptions.PARALLELISM_INFER_MAX_PARALLELISM
                                .key()
                        + " must be > 0");
        this.maxParallelism = maxParallelism;
    }
}
