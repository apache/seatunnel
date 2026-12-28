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

package org.apache.seatunnel.engine.cluster.metadata;

import org.junit.jupiter.api.Test;

import java.util.Arrays;
import java.util.Collections;
import java.util.List;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;

class MetadataCodecTest {

    private static List<MetadataRecord> allRecordTypes() {
        return Arrays.asList(
                new MetadataRecords.JobSubmitted(
                        1, "job", 100, JobLifecycleState.CREATED, "digest"),
                new MetadataRecords.JobStateChanged(1, JobLifecycleState.RUNNING, 200),
                new MetadataRecords.JobRemoved(2),
                new MetadataRecords.PipelineStateChanged(1, 0, "RUNNING", 210),
                new MetadataRecords.TaskGroupStateChanged(1, 0, 7, "RUNNING", 220),
                new MetadataRecords.SlotAssigned("slot-a", 1, 0),
                new MetadataRecords.SlotReleased("slot-a", 1),
                new MetadataRecords.CheckpointCompleted(1, 0, 3, 300),
                new MetadataRecords.CheckpointCoordinatorStateChanged(1, "IN_PROGRESS"),
                new MetadataRecords.ErrorHandlerCounterChanged(1, "errors", 4),
                new MetadataRecords.CleanupPending(1, "pipeline"),
                new MetadataRecords.CleanupDone(1, "pipeline"),
                new MetadataRecords.ConnectorJarRefChanged("jar", -1),
                new MetadataRecords.JobFinished(
                        1, JobLifecycleState.FINISHED, 400, "vertex", "metrics"),
                new MetadataRecords.WorkerRegistered("w1", "p1", 1, "host:1"),
                new MetadataRecords.WorkerFenced("w1", 2, "lease expired"),
                new MetadataRecords.WorkerRemoved("w2"),
                new MetadataRecords.IdBlockAllocated(100, 10),
                new MetadataRecords.FeatureLevelChanged(2),
                new MetadataRecords.ControllerSetChanged(Arrays.asList("c1", "c2")),
                new MetadataRecords.PurgeFinishedJobs(Arrays.asList(1L, 2L)));
    }

    @Test
    void roundTripsEveryRecordType() {
        List<MetadataRecord> records = allRecordTypes();

        byte[] encoded = MetadataCodec.encodeBatch(records);

        assertEquals(records, MetadataCodec.decodeBatch(encoded));
    }

    @Test
    void roundTripsASnapshot() {
        MetadataStateMachine machine = new MetadataStateMachine();
        machine.applyBatch(
                Arrays.asList(
                        new MetadataRecords.JobSubmitted(
                                1, "job", 100, JobLifecycleState.CREATED, "digest"),
                        new MetadataRecords.JobStateChanged(1, JobLifecycleState.RUNNING, 200),
                        new MetadataRecords.PipelineStateChanged(1, 0, "RUNNING", 210),
                        new MetadataRecords.TaskGroupStateChanged(1, 0, 7, "RUNNING", 220),
                        new MetadataRecords.CheckpointCompleted(1, 0, 3, 300),
                        new MetadataRecords.CheckpointCoordinatorStateChanged(1, "IDLE"),
                        new MetadataRecords.SlotAssigned("slot-a", 1, 0),
                        new MetadataRecords.WorkerRegistered("w1", "p1", 1, "host:1"),
                        new MetadataRecords.WorkerFenced("w1", 1, "lease expired"),
                        new MetadataRecords.CleanupPending(1, "pipeline"),
                        new MetadataRecords.ErrorHandlerCounterChanged(1, "errors", 4),
                        new MetadataRecords.ConnectorJarRefChanged("jar", 2),
                        new MetadataRecords.IdBlockAllocated(1000, 100),
                        new MetadataRecords.FeatureLevelChanged(1),
                        new MetadataRecords.ControllerSetChanged(Arrays.asList("c1", "c2"))));

        MetadataSnapshot snapshot = machine.snapshot();
        byte[] encoded = MetadataCodec.encodeSnapshot(snapshot);
        MetadataSnapshot decoded = MetadataCodec.decodeSnapshot(encoded);

        assertArrayEquals(encoded, MetadataCodec.encodeSnapshot(decoded));
        assertEquals(snapshot.getJobs(), decoded.getJobs());
        assertEquals(snapshot.getSlots(), decoded.getSlots());
        assertEquals(snapshot.getWorkers(), decoded.getWorkers());
        assertEquals(snapshot.getNextIdBlockStart(), decoded.getNextIdBlockStart());
        assertEquals(snapshot.getFeatureLevel(), decoded.getFeatureLevel());
        assertEquals(snapshot.getControllerIds(), decoded.getControllerIds());
    }

    @Test
    void rejectsForeignOrNewerPayloads() {
        byte[] encoded = MetadataCodec.encodeBatch(Collections.emptyList());

        byte[] foreign = encoded.clone();
        foreign[0] = 0;
        assertThrows(IllegalArgumentException.class, () -> MetadataCodec.decodeBatch(foreign));

        byte[] newer = encoded.clone();
        newer[5] = (byte) (MetadataCodec.FORMAT_VERSION + 1);
        assertThrows(IllegalArgumentException.class, () -> MetadataCodec.decodeBatch(newer));
    }

    @Test
    void rejectsTruncatedPayloads() {
        byte[] encoded = MetadataCodec.encodeBatch(allRecordTypes());
        byte[] truncated = Arrays.copyOf(encoded, encoded.length - 3);

        assertThrows(IllegalArgumentException.class, () -> MetadataCodec.decodeBatch(truncated));
    }

    @Test
    void rejectsUnknownRecordTypeIds() {
        byte[] encoded = MetadataCodec.encodeBatch(Collections.emptyList());
        byte[] unknown = Arrays.copyOf(encoded, encoded.length + 4);
        writeInt(unknown, 6, 1);
        writeInt(unknown, encoded.length, 9999);

        assertThrows(IllegalArgumentException.class, () -> MetadataCodec.decodeBatch(unknown));
    }

    private static void writeInt(byte[] target, int offset, int value) {
        target[offset] = (byte) (value >>> 24);
        target[offset + 1] = (byte) (value >>> 16);
        target[offset + 2] = (byte) (value >>> 8);
        target[offset + 3] = (byte) value;
    }
}
