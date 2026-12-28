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

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

class MetadataSnapshotDumpTest {

    @Test
    void rendersAnEmptySnapshotDeterministically() {
        String dump = MetadataSnapshotDump.describe(MetadataSnapshot.empty());

        assertTrue(dump.contains("controllers:"));
        assertTrue(dump.contains("jobs: 0"));
        assertTrue(dump.contains("finished jobs: 0"));
        assertTrue(dump.contains("slots: 0"));
        assertTrue(dump.contains("workers: 0"));
        assertTrue(dump.contains("cleanups: 0"));
        assertEquals(dump, MetadataSnapshotDump.describe(MetadataSnapshot.empty()));
    }

    @Test
    void decodesTheSameBytesTheLogWrites() {
        byte[] payload = MetadataCodec.encodeSnapshot(MetadataSnapshot.empty());

        assertEquals(
                MetadataSnapshotDump.describe(MetadataSnapshot.empty()),
                MetadataSnapshotDump.describe(payload));
    }

    @Test
    void rejectsPayloadThatIsNotASnapshot() {
        assertThrows(
                RuntimeException.class, () -> MetadataSnapshotDump.describe(new byte[] {1, 2, 3}));
    }
}
