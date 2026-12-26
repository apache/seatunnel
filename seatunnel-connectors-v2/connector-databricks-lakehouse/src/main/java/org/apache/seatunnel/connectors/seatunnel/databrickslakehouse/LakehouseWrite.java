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
package org.apache.seatunnel.connectors.seatunnel.databrickslakehouse;

import java.io.Serializable;
import java.util.List;

/**
 * Defines the writer state and immutable file manifests exchanged by the sink.
 *
 * <p>Data rows and bearer credentials stay outside engine checkpoint metadata.
 */
final class LakehouseWrite {
    private LakehouseWrite() {}

    static String identity(LakehouseConfig config, String scope, int writer, long sequence) {
        return config.loadId + "_" + scope.substring(0, 24) + "_w" + writer + "_n" + sequence;
    }

    /**
     * Records one writer's progress and any CDC preimage paired across a checkpoint.
     *
     * <p>The saved preimage contains only its hashed primary key.
     */
    static final class State implements Serializable {
        private static final long serialVersionUID = 1L;
        final String scope;
        final int writer;
        final int parallelism;
        final long sequence;
        final String beforeKey;

        State(String scope, int writer, int parallelism, long sequence, String beforeKey) {
            this.scope = scope;
            this.writer = writer;
            this.parallelism = parallelism;
            this.sequence = sequence;
            this.beforeKey = beforeKey;
        }
    }

    /**
     * Describes a staged file and its exact immutable content.
     *
     * <p>The writer and sequence also form the stable provider file identity across retries.
     */
    static final class File implements Serializable {
        private static final long serialVersionUID = 1L;
        final int writer;
        final long sequence;
        final String digest;
        final int size;
        final int rows;

        File(int writer, long sequence, String digest, int size, int rows) {
            this.writer = writer;
            this.sequence = sequence;
            this.digest = digest;
            this.size = size;
            this.rows = rows;
        }

        String fingerprint(String scope) {
            return LakehouseConfig.hash(
                    scope + "\n" + writer + "\n" + sequence + "\n" + digest + "\n" + size + "\n"
                            + rows);
        }
    }

    /**
     * Carries ordered references for a single writer or aggregate checkpoint.
     *
     * <p>Committing the same batch again verifies the same files and durable markers.
     */
    static final class Batch implements Serializable {
        private static final long serialVersionUID = 1L;
        final String scope;
        final List<File> files;

        Batch(String scope, List<File> files) {
            this.scope = scope;
            this.files = List.copyOf(files);
        }
    }
}
