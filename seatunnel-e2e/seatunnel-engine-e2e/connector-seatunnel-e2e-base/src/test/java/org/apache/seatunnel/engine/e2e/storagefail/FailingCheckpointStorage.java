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

package org.apache.seatunnel.engine.e2e.storagefail;

import org.apache.seatunnel.engine.checkpoint.storage.PipelineState;
import org.apache.seatunnel.engine.checkpoint.storage.exception.CheckpointStorageException;
import org.apache.seatunnel.engine.checkpoint.storage.localfile.LocalFileStorage;

import lombok.extern.slf4j.Slf4j;

import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

/**
 * Checkpoint storage that rejects a configurable number of writes and then delegates to the real
 * local-file storage.
 *
 * <p>The failure is injected exactly at {@link #storeCheckPoint(PipelineState)}, the point where
 * the coordinator turns a fully acknowledged checkpoint into a durable recovery point. The rejected
 * writes never touch the underlying storage, so a failed checkpoint cannot leave a readable file
 * behind: the test can prove that only successfully stored checkpoints exist.
 *
 * <p>The storage also exposes a publication handshake. {@code LocalFileStorage} creates the final
 * checkpoint file before it writes the payload, so an independent reader can deserialize a file
 * that is still being written. The test arms {@link #holdNextPublication()} to park the next real
 * publication before it touches the file, observes storage and the client selection against that
 * acknowledged quiescent state, and releases the hold again. The hold is bounded, so a test that
 * fails before releasing it cannot block the member shutdown.
 */
@Slf4j
public class FailingCheckpointStorage extends LocalFileStorage {

    /**
     * Hard bound for one held publication. The test releases the hold as soon as it has captured
     * its observation, but a failure in between must not be able to park the checkpoint completion
     * (and the cleanup that waits for it) forever. The bound stays below the fixture's checkpoint
     * timeout (30s) so a resumed publication can still complete its checkpoint.
     */
    private static final long MAX_PUBLICATION_HOLD_MILLIS = 25_000L;

    private static final AtomicInteger REMAINING_FAILURES = new AtomicInteger();

    private static final AtomicInteger STORE_ATTEMPTS = new AtomicInteger();

    private static final List<Long> REJECTED_CHECKPOINT_IDS = new CopyOnWriteArrayList<>();

    private static final List<Long> STORED_CHECKPOINT_IDS = new CopyOnWriteArrayList<>();

    /** Guards the publication handshake state below. */
    private static final Object PUBLICATION_LOCK = new Object();

    /** Whether the next delegated store must park before it creates the checkpoint file. */
    private static boolean publicationHoldArmed;

    /** Whether a store is currently parked by the handshake. */
    private static boolean publicationHeld;

    /** Checkpoint id of the store parked by the handshake, or {@code -1} when none is parked. */
    private static long heldCheckpointId = -1L;

    public FailingCheckpointStorage(Map<String, String> configuration) {
        super(configuration);
    }

    /** Resets the static injection state before a test starts. */
    public static void reset(int failuresToInject) {
        releasePublicationHold();
        REMAINING_FAILURES.set(failuresToInject);
        STORE_ATTEMPTS.set(0);
        REJECTED_CHECKPOINT_IDS.clear();
        STORED_CHECKPOINT_IDS.clear();
    }

    public static int storeAttempts() {
        return STORE_ATTEMPTS.get();
    }

    public static List<Long> rejectedCheckpointIds() {
        return REJECTED_CHECKPOINT_IDS;
    }

    /**
     * Snapshot of the checkpoints whose delegated write already returned, so storage is known to
     * hold their complete payload.
     */
    public static Set<Long> storedCheckpointIds() {
        return new LinkedHashSet<>(STORED_CHECKPOINT_IDS);
    }

    /**
     * Arms the publication handshake: the next store call that is going to touch the storage files
     * parks before it creates the checkpoint file until {@link #releasePublicationHold()} is
     * called. A call rejected by the injected failure returns before the file is created and does
     * not consume the hold.
     *
     * <p>The engine starts the next checkpoint only after the previous completion returned, and
     * that completion also performs retention deletes, so a parked publication means every
     * checkpoint file in storage is fully written and nothing is about to publish or delete one.
     */
    public static void holdNextPublication() {
        synchronized (PUBLICATION_LOCK) {
            publicationHoldArmed = true;
        }
    }

    /**
     * Waits until a store call is parked by the handshake.
     *
     * @param timeout how long to wait for the parked publication
     * @param unit unit of {@code timeout}
     * @return whether a publication is held within the timeout
     */
    public static boolean awaitHeldPublication(long timeout, TimeUnit unit)
            throws InterruptedException {
        long deadline = System.nanoTime() + unit.toNanos(timeout);
        synchronized (PUBLICATION_LOCK) {
            while (!publicationHeld) {
                long remaining = deadline - System.nanoTime();
                if (remaining <= 0) {
                    return false;
                }
                TimeUnit.NANOSECONDS.timedWait(PUBLICATION_LOCK, remaining);
            }
            return true;
        }
    }

    /**
     * Checkpoint id of the publication currently parked by the handshake, or {@code -1} when no
     * publication is parked. Storage must not hold any file for this id yet: the parking happens
     * before the writer touches the file.
     */
    public static long heldCheckpointId() {
        synchronized (PUBLICATION_LOCK) {
            return publicationHeld ? heldCheckpointId : -1L;
        }
    }

    /**
     * Releases a parked publication and disarms the handshake. Safe to call when nothing is held,
     * so every cleanup path can call it unconditionally.
     */
    public static void releasePublicationHold() {
        synchronized (PUBLICATION_LOCK) {
            publicationHoldArmed = false;
            heldCheckpointId = -1L;
            if (publicationHeld) {
                publicationHeld = false;
                PUBLICATION_LOCK.notifyAll();
            }
        }
    }

    @Override
    public String storeCheckPoint(PipelineState state) throws CheckpointStorageException {
        STORE_ATTEMPTS.incrementAndGet();
        int failuresLeft = REMAINING_FAILURES.getAndUpdate(value -> Math.max(0, value - 1));
        if (failuresLeft > 0) {
            REJECTED_CHECKPOINT_IDS.add(state.getCheckpointId());
            throw new CheckpointStorageException(
                    "Injected checkpoint storage write failure for job "
                            + state.getJobId()
                            + ", pipeline "
                            + state.getPipelineId()
                            + ", checkpoint "
                            + state.getCheckpointId());
        }
        // Park before the file is touched: while this call waits, storage holds only completely
        // written checkpoints and no other writer or retention delete can run.
        awaitPublicationPermit(state.getCheckpointId());
        String location = super.storeCheckPoint(state);
        STORED_CHECKPOINT_IDS.add(state.getCheckpointId());
        return location;
    }

    /** Parks the current publication while the handshake is armed, bounded by its safety limit. */
    private static void awaitPublicationPermit(long checkpointId) {
        synchronized (PUBLICATION_LOCK) {
            if (!publicationHoldArmed) {
                return;
            }
            publicationHoldArmed = false;
            publicationHeld = true;
            heldCheckpointId = checkpointId;
            PUBLICATION_LOCK.notifyAll();
            long deadline =
                    System.nanoTime() + TimeUnit.MILLISECONDS.toNanos(MAX_PUBLICATION_HOLD_MILLIS);
            try {
                while (publicationHeld) {
                    long remaining = deadline - System.nanoTime();
                    if (remaining <= 0) {
                        publicationHeld = false;
                        heldCheckpointId = -1L;
                        log.warn(
                                "The publication of checkpoint {} was held for more than {}ms, "
                                        + "resuming it so cleanup cannot block",
                                checkpointId,
                                MAX_PUBLICATION_HOLD_MILLIS);
                        return;
                    }
                    TimeUnit.NANOSECONDS.timedWait(PUBLICATION_LOCK, remaining);
                }
            } catch (InterruptedException e) {
                publicationHeld = false;
                heldCheckpointId = -1L;
                Thread.currentThread().interrupt();
                log.warn(
                        "Interrupted while holding the publication of checkpoint {}",
                        checkpointId,
                        e);
            }
        }
    }
}
