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

package org.apache.seatunnel.engine.server.task.source;

import org.apache.seatunnel.api.serialization.Serializer;
import org.apache.seatunnel.api.source.SourceSplit;
import org.apache.seatunnel.engine.common.config.server.ManagedSourceRuntimeConfig;

import java.util.ArrayList;
import java.util.List;
import java.util.UUID;

/** One bounded assignment. Neither a failed offer nor sizing the next split consumes a sequence. */
final class SourceAssignmentBatch {
    final String commandId = UUID.randomUUID().toString();
    final String groupId = UUID.randomUUID().toString();
    final List<String> ids = new ArrayList<>();
    final List<byte[]> payloads = new ArrayList<>();

    <T extends SourceSplit> SourceAssignmentBatch(
            List<T> splits,
            Serializer<T> serializer,
            String attemptId,
            ManagedSourceRuntimeConfig config,
            long retainedBytes) {
        int limit = config.getMaxCommandPayloadBytes();
        int forward = SourceCommandCodec.splitAssignmentBaseSize();
        int reverse = SourceCommandCodec.commandAppliedBaseSize(commandId);
        long ledger = SourceAssignmentTracker.Entry.headerBytes(commandId, groupId, attemptId);
        for (T split : splits) {
            if (ids.size() == SourceCommandCodec.maxCollectionSize()) {
                break;
            }
            String id = split.splitId();
            byte[] bytes;
            try {
                bytes = serializer.serialize(split);
            } catch (Exception exception) {
                throw new IllegalStateException(
                        "Failed to serialize Source split " + id, exception);
            }
            int entry = SourceCommandCodec.splitAssignmentEntrySize(id, bytes);
            int proof = SourceCommandCodec.readerCheckpointReportEntrySize(id);
            // The ledger retains raw IDs and bytes, not their two wire length prefixes.
            long raw = entry - 2L * Integer.BYTES;
            if (entry > limit - forward
                    || proof > limit - reverse
                    || raw > config.getAssignmentTrackerMaxBytes() - ledger) {
                if (ids.isEmpty()) {
                    throw new IllegalArgumentException(
                            "Source split "
                                    + id
                                    + " cannot fit an empty assignment window: encoded="
                                    + entry
                                    + ", payload limit="
                                    + limit
                                    + ", ledger limit="
                                    + config.getAssignmentTrackerMaxBytes());
                }
                break;
            }
            if (raw > config.getAssignmentTrackerMaxBytes() - ledger - retainedBytes) {
                break;
            }
            ids.add(id);
            payloads.add(bytes);
            ledger += raw;
            forward += entry;
            reverse += proof;
        }
    }
}
