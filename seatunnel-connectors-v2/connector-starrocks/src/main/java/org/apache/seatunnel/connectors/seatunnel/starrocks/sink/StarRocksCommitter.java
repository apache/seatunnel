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

package org.apache.seatunnel.connectors.seatunnel.starrocks.sink;

import org.apache.seatunnel.api.sink.SinkAggregatedCommitter;
import org.apache.seatunnel.connectors.seatunnel.starrocks.client.StarRocksTransactionClient;
import org.apache.seatunnel.connectors.seatunnel.starrocks.config.SinkConfig;

import lombok.RequiredArgsConstructor;

import java.io.IOException;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;
import java.util.stream.Collectors;

/** Checkpoints contain only prepared labels. Recovery commits the same labels idempotently. */
@RequiredArgsConstructor
final class StarRocksCommitter implements SinkAggregatedCommitter<String, String[]> {
    private final SinkConfig config;

    @Override
    public String[] combine(List<String> labels) {
        return labels.toArray(new String[0]);
    }

    @Override
    public List<String[]> commit(List<String[]> checkpoints) throws IOException {
        StarRocksTransactionClient client = new StarRocksTransactionClient(config);
        for (String label : labels(checkpoints)) {
            client.commit(label);
        }
        return Collections.emptyList();
    }

    @Override
    public void abort(List<String[]> checkpoints) throws IOException {
        StarRocksTransactionClient client = new StarRocksTransactionClient(config);
        IOException firstFailure = null;
        for (String label : labels(checkpoints)) {
            try {
                client.rollback(label);
            } catch (IOException failure) {
                if (firstFailure == null) {
                    firstFailure = failure;
                } else {
                    firstFailure.addSuppressed(failure);
                }
            }
        }
        if (firstFailure != null) {
            throw firstFailure;
        }
    }

    private static List<String> labels(List<String[]> checkpoints) {
        // Zeta passes null when an empty checkpoint is aborted.
        if (checkpoints == null) {
            return Collections.emptyList();
        }
        return checkpoints.stream().flatMap(Arrays::stream).collect(Collectors.toList());
    }

    @Override
    public void close() {}
}
