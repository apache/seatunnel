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

    private final MetadataStateMachine view;
    private final MetadataCommitter committer;
    private final int blockSize;
    private long next;
    private long endExclusive;

    public BlockIdAllocator(MetadataStateMachine view, MetadataCommitter committer, int blockSize) {
        this.view = Objects.requireNonNull(view, "view");
        this.committer = Objects.requireNonNull(committer, "committer");
        if (blockSize <= 0 || blockSize > 1_000_000) {
            throw new IllegalArgumentException(
                    "blockSize must be in [1, 1000000], got " + blockSize);
        }
        this.blockSize = blockSize;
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
        long start = view.nextIdBlockStart();
        if (start > Long.MAX_VALUE - blockSize) {
            throw new IllegalStateException("Job id space is exhausted at " + start);
        }
        committer.commit(
                Collections.singletonList(new MetadataRecords.IdBlockAllocated(start, blockSize)));
        next = start;
        endExclusive = start + blockSize;
    }
}
