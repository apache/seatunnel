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

package org.apache.seatunnel.engine.cluster.committer;

import org.apache.seatunnel.engine.cluster.exception.ClusterUnavailableException;
import org.apache.seatunnel.engine.cluster.metadata.JobLifecycleState;
import org.apache.seatunnel.engine.cluster.metadata.MetadataRecord;
import org.apache.seatunnel.engine.cluster.metadata.MetadataRecords;

import org.junit.jupiter.api.Test;

import java.util.Collections;
import java.util.List;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

class BoundedMetadataCommitterTest {

    private static final List<MetadataRecord> BATCH =
            Collections.singletonList(
                    new MetadataRecords.JobStateChanged(1, JobLifecycleState.RUNNING, 100));

    @Test
    void failsFastWhenTheCommitQueueIsFull() throws Exception {
        BlockingCommitter delegate = new BlockingCommitter();
        BoundedMetadataCommitter committer =
                new BoundedMetadataCommitter(
                        delegate, 1, BoundedMetadataCommitter.OverflowPolicy.FAIL_FAST, 0);
        ExecutorService executor = Executors.newSingleThreadExecutor();
        try {
            Future<?> first = executor.submit(() -> committer.commit(BATCH));
            assertTrue(delegate.entered.await(5, TimeUnit.SECONDS));

            assertThrows(ClusterUnavailableException.class, () -> committer.commit(BATCH));
            assertEquals(1, committer.inFlight());

            delegate.release.countDown();
            first.get(5, TimeUnit.SECONDS);
            assertEquals(0, committer.inFlight());
        } finally {
            executor.shutdownNow();
        }
    }

    @Test
    void blocksUntilCapacityIsAvailable() throws Exception {
        BlockingCommitter delegate = new BlockingCommitter();
        BoundedMetadataCommitter committer =
                new BoundedMetadataCommitter(
                        delegate, 1, BoundedMetadataCommitter.OverflowPolicy.BLOCK, 5_000);
        ExecutorService executor = Executors.newFixedThreadPool(2);
        try {
            Future<?> first = executor.submit(() -> committer.commit(BATCH));
            assertTrue(delegate.entered.await(5, TimeUnit.SECONDS));

            Future<?> second = executor.submit(() -> committer.commit(BATCH));
            Thread.sleep(50L);
            assertEquals(1, committer.inFlight());

            delegate.release.countDown();
            first.get(5, TimeUnit.SECONDS);
            second.get(5, TimeUnit.SECONDS);
            assertEquals(0, committer.inFlight());
        } finally {
            executor.shutdownNow();
        }
    }

    @Test
    void releasesCapacityAfterAFailedCommit() {
        MetadataCommitter failing =
                records -> {
                    throw new IllegalStateException("leader lost");
                };
        BoundedMetadataCommitter committer =
                new BoundedMetadataCommitter(
                        failing, 1, BoundedMetadataCommitter.OverflowPolicy.FAIL_FAST, 0);

        assertThrows(IllegalStateException.class, () -> committer.commit(BATCH));
        assertEquals(0, committer.inFlight());
        assertThrows(IllegalStateException.class, () -> committer.commit(BATCH));
    }

    private static final class BlockingCommitter implements MetadataCommitter {

        private final CountDownLatch entered = new CountDownLatch(1);
        private final CountDownLatch release = new CountDownLatch(1);

        @Override
        public void commit(List<MetadataRecord> records) {
            entered.countDown();
            try {
                if (!release.await(10, TimeUnit.SECONDS)) {
                    throw new IllegalStateException("test did not release the commit");
                }
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                throw new IllegalStateException("interrupted", e);
            }
        }
    }
}
