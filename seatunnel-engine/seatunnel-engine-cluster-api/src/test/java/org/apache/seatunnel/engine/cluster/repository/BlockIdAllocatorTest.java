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

package org.apache.seatunnel.engine.cluster.repository;

import org.apache.seatunnel.engine.cluster.committer.InMemoryMetadataCommitter;
import org.apache.seatunnel.engine.cluster.committer.MetadataCommitter;
import org.apache.seatunnel.engine.cluster.metadata.MetadataRecords;
import org.apache.seatunnel.engine.cluster.metadata.MetadataStateMachine;

import org.junit.jupiter.api.Test;

import java.util.Collections;
import java.util.concurrent.atomic.AtomicInteger;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;

class BlockIdAllocatorTest {

    private final MetadataStateMachine state = new MetadataStateMachine();
    private final InMemoryMetadataCommitter committer = new InMemoryMetadataCommitter(state);

    @Test
    void handsOutIdsFromCommittedBlocks() {
        BlockIdAllocator allocator = new BlockIdAllocator(state, committer, 2);

        assertEquals(1L, allocator.nextId());
        assertEquals(2L, allocator.nextId());
        assertEquals(3L, allocator.nextId());
        assertEquals(5L, state.nextIdBlockStart());
    }

    @Test
    void aNewAllocatorNeverReusesIds() {
        BlockIdAllocator first = new BlockIdAllocator(state, committer, 2);
        first.nextId();
        first.nextId();

        BlockIdAllocator second = new BlockIdAllocator(state, committer, 2);

        assertEquals(3L, second.nextId());
        assertEquals(4L, second.nextId());
    }

    @Test
    void aFailedBlockCommitHandsOutNoId() {
        AtomicInteger failures = new AtomicInteger(1);
        MetadataCommitter failingOnce =
                records -> {
                    if (failures.getAndDecrement() > 0) {
                        throw new IllegalStateException("simulated majority loss");
                    }
                    committer.commit(records);
                };
        BlockIdAllocator allocator = new BlockIdAllocator(state, failingOnce, 2);

        assertThrows(IllegalStateException.class, allocator::nextId);
        assertEquals(1L, state.nextIdBlockStart());

        assertEquals(1L, allocator.nextId());
        assertEquals(2L, allocator.nextId());
    }

    @Test
    void startsAQuorumClusterAboveTheHazelcastFlakeIdSpace() {
        BlockIdAllocator allocator =
                new BlockIdAllocator(state, committer, 2, BlockIdAllocator.FIRST_ENGINE_ID);

        assertEquals(BlockIdAllocator.FIRST_ENGINE_ID, allocator.nextId());
        assertEquals(BlockIdAllocator.FIRST_ENGINE_ID + 1, allocator.nextId());
        assertEquals(BlockIdAllocator.FIRST_ENGINE_ID + 2, state.nextIdBlockStart());
    }

    @Test
    void neverDropsBelowAnAlreadyCommittedBlock() {
        committer.commit(
                Collections.singletonList(
                        new MetadataRecords.IdBlockAllocated(
                                BlockIdAllocator.FIRST_ENGINE_ID + 100, 10)));
        BlockIdAllocator allocator =
                new BlockIdAllocator(state, committer, 2, BlockIdAllocator.FIRST_ENGINE_ID);

        assertEquals(BlockIdAllocator.FIRST_ENGINE_ID + 110, allocator.nextId());
    }

    @Test
    void rejectsAnInvalidBlockSize() {
        assertThrows(
                IllegalArgumentException.class, () -> new BlockIdAllocator(state, committer, 0));
        assertThrows(
                IllegalArgumentException.class,
                () -> new BlockIdAllocator(state, committer, 1_000_001));
    }
}
