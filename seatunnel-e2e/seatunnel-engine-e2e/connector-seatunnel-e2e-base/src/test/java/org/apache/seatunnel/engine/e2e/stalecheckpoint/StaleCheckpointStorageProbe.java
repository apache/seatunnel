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

package org.apache.seatunnel.engine.e2e.stalecheckpoint;

import org.apache.seatunnel.engine.checkpoint.storage.PipelineState;

import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.atomic.AtomicLong;

/**
 * Process-wide bookkeeping of the checkpoint writes performed by {@link
 * StaleCheckpointTrackingStorage}.
 *
 * <p>The test needs to separate the checkpoints stored by a superseded restore attempt from the
 * ones stored by the attempt that is currently running, although both attempts write into the same
 * job directory and reuse the same checkpoint ids. Neither the id nor the job id distinguishes
 * them; only the order of the writes does. Each event therefore carries a monotonically increasing
 * sequence number and the wall-clock time at which the write completed.
 */
public final class StaleCheckpointStorageProbe {

    private static final List<StoreEvent> STORE_EVENTS = new CopyOnWriteArrayList<>();

    private static final AtomicLong SEQUENCE = new AtomicLong();

    private StaleCheckpointStorageProbe() {}

    public static void reset() {
        STORE_EVENTS.clear();
        SEQUENCE.set(0L);
    }

    static void recordStore(PipelineState state) {
        STORE_EVENTS.add(
                new StoreEvent(
                        SEQUENCE.incrementAndGet(),
                        state.getJobId(),
                        state.getPipelineId(),
                        state.getCheckpointId(),
                        System.currentTimeMillis()));
    }

    public static List<StoreEvent> storeEvents() {
        return new ArrayList<>(STORE_EVENTS);
    }

    /** One successful {@code storeCheckPoint} call. */
    public static final class StoreEvent {

        private final long sequence;
        private final String jobId;
        private final int pipelineId;
        private final long checkpointId;
        private final long recordedAtMillis;

        private StoreEvent(
                long sequence,
                String jobId,
                int pipelineId,
                long checkpointId,
                long recordedAtMillis) {
            this.sequence = sequence;
            this.jobId = jobId;
            this.pipelineId = pipelineId;
            this.checkpointId = checkpointId;
            this.recordedAtMillis = recordedAtMillis;
        }

        public long getSequence() {
            return sequence;
        }

        public String getJobId() {
            return jobId;
        }

        public int getPipelineId() {
            return pipelineId;
        }

        public long getCheckpointId() {
            return checkpointId;
        }

        public long getRecordedAtMillis() {
            return recordedAtMillis;
        }

        @Override
        public String toString() {
            return "#"
                    + sequence
                    + "{job="
                    + jobId
                    + ", pipeline="
                    + pipelineId
                    + ", checkpoint="
                    + checkpointId
                    + ", at="
                    + recordedAtMillis
                    + '}';
        }
    }

    /** Describes the recorded writes, for assertion messages. */
    public static String describe() {
        return storeEvents().toString();
    }
}
