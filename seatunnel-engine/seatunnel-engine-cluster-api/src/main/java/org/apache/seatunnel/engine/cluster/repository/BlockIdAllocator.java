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

import org.apache.seatunnel.api.annotation.Experimental;
import org.apache.seatunnel.engine.cluster.committer.MetadataCommitter;
import org.apache.seatunnel.engine.cluster.metadata.MetadataRecords;
import org.apache.seatunnel.engine.cluster.metadata.MetadataStateMachine;

import java.util.Collections;
import java.util.Objects;

/**
 * Block-based id allocation over the authoritative metadata.
 *
 * <p>A block is committed through the metadata log before any id from it is handed out, so a new
 * coordinator can never reissue ids used by the previous one, regardless of clock skew. Ids inside
 * a committed block are handed out from local memory; the block is large enough that the commit is
 * off the normal submission path.
 */
@Experimental
public final class BlockIdAllocator implements IdBlockAllocator {

    public static final int DEFAULT_BLOCK_SIZE = 10_000;

    /**
     * First id a cluster built on this control plane hands out.
     *
     * <p>Job ids are a compatibility contract: a restored job is passed its previous id, and the id
     * is also the checkpoint directory name. The Hazelcast control plane allocates them with a
     * 63-bit {@code FlakeIdGenerator} whose value encodes the current time, so a quorum id space
     * that started at 1 would eventually collide with an id a Hazelcast cluster already issued.
     * Starting at {@code 2^62} stays above the FlakeId layout for decades while leaving about half
     * the {@code long} range for quorum ids.
     */
    public static final long FIRST_ENGINE_ID = 1L << 62;

    private final MetadataStateMachine view;
    private final MetadataCommitter committer;
    private final int blockSize;
    private final long idFloor;
    private long next;
    private long endExclusive;

    public BlockIdAllocator(MetadataStateMachine view, MetadataCommitter committer, int blockSize) {
        this(view, committer, blockSize, 1L);
    }

    public BlockIdAllocator(
            MetadataStateMachine view, MetadataCommitter committer, int blockSize, long idFloor) {
        this.view = Objects.requireNonNull(view, "view");
        this.committer = Objects.requireNonNull(committer, "committer");
        if (blockSize <= 0 || blockSize > 1_000_000) {
            throw new IllegalArgumentException(
                    "blockSize must be in [1, 1000000], got " + blockSize);
        }
        if (idFloor < 1) {
            throw new IllegalArgumentException("idFloor must be positive, got " + idFloor);
        }
        this.blockSize = blockSize;
        this.idFloor = idFloor;
    }

    public BlockIdAllocator(MetadataStateMachine view, MetadataCommitter committer) {
        this(view, committer, DEFAULT_BLOCK_SIZE);
    }

    @Override
    public synchronized long nextId() {
        if (next >= endExclusive) {
            allocateBlock();
        }
        return next++;
    }

    private void allocateBlock() {
        long start = Math.max(view.nextIdBlockStart(), idFloor);
        if (start > Long.MAX_VALUE - blockSize) {
            throw new IllegalStateException("Job id space is exhausted at " + start);
        }
        committer.commit(
                Collections.singletonList(new MetadataRecords.IdBlockAllocated(start, blockSize)));
        next = start;
        endExclusive = start + blockSize;
    }
}
