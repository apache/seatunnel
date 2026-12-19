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

import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;

/**
 * Process-wide bookkeeping of the checkpoint writes and takeover reads performed by {@link
 * StaleCheckpointTrackingStorage}.
 *
 * <p>A checkpoint id alone cannot identify which attempt wrote a durable checkpoint: two attempts
 * restored from the same savepoint keep the job id and reuse the checkpoint ids, so the store holds
 * two different states under one {@code job/pipeline/checkpoint id} triple. Every event therefore
 * carries
 *
 * <ul>
 *   <li>a monotonically increasing {@code sequence} shared by stores and reads, which establishes
 *       the durable write order that the real storage selection resolves;
 *   <li>the {@code attempt} (a test-owned execution epoch) that was active when the event was
 *       recorded, so a write of the superseded attempt can be told from a write of the current one;
 *   <li>the {@code storageInstance} that performed the operation, so the takeover read and the
 *       writes of the surviving master can be separated from writes of the stopped master;
 *   <li>the location returned by the delegate store and a fingerprint of the exact serialized
 *       {@code PipelineState} bytes, so the state the takeover read actually selected can be
 *       compared with the state a given write stored.
 * </ul>
 *
 * <p>The probe is test-owned and only observes the real {@code LocalFileStorage} delegate; it does
 * not participate in checkpoint selection.
 */
public final class StaleCheckpointStorageProbe {

    /**
     * The attempt of events recorded before {@link #beginAttempt()} was called. Attempts start at
     * {@code 1}, so this value also means "no write is held"; a store recorded before any attempt
     * can therefore never be held by accident.
     */
    private static final long NO_ATTEMPT = 0L;

    /** No {@code states} bytes, or an unresolvable state, is described with this fingerprint. */
    private static final String NO_FINGERPRINT = "none";

    /**
     * Upper bound for a held write. The test releases the hold itself once the failover is over, so
     * this only bounds a leaked hold if the test dies unexpectedly.
     */
    private static final long STORE_HOLD_TIMEOUT_MILLIS = TimeUnit.MINUTES.toMillis(10);

    private static final List<StoreEvent> STORE_EVENTS = new CopyOnWriteArrayList<>();

    private static final List<TakeoverRead> TAKEOVER_READS = new CopyOnWriteArrayList<>();

    /** One counter for stores and reads, so their relative order is well defined. */
    private static final AtomicLong SEQUENCE = new AtomicLong();

    private static final AtomicLong STORAGE_INSTANCES = new AtomicLong();

    private static final AtomicLong ATTEMPT = new AtomicLong(NO_ATTEMPT);

    private static final AtomicLong HELD_ATTEMPT = new AtomicLong(NO_ATTEMPT);

    private static final AtomicReference<StoreEvent> HELD_EVENT = new AtomicReference<>();

    private static final AtomicReference<CountDownLatch> HELD_LATCH = new AtomicReference<>();

    private StaleCheckpointStorageProbe() {}

    public static void reset() {
        releaseHeldStore();
        STORE_EVENTS.clear();
        TAKEOVER_READS.clear();
        SEQUENCE.set(0L);
        STORAGE_INSTANCES.set(0L);
        ATTEMPT.set(NO_ATTEMPT);
    }

    /**
     * Starts a test-owned execution epoch. Every store or read recorded afterwards, until the next
     * call, is tagged with the returned value.
     *
     * @return the started epoch
     */
    public static long beginAttempt() {
        return ATTEMPT.incrementAndGet();
    }

    /** The attempt that is currently active, i.e. the one new events are tagged with. */
    public static long currentAttempt() {
        return ATTEMPT.get();
    }

    /** The current value of the shared store/read sequence, usable as a cursor. */
    public static long sequenceCursor() {
        return SEQUENCE.get();
    }

    /** Allocates the identity of a storage instance, called when the storage is constructed. */
    static long newStorageInstance() {
        return STORAGE_INSTANCES.incrementAndGet();
    }

    /** Records one successful {@code storeCheckPoint} call of the given storage instance. */
    static void recordStore(long storageInstance, PipelineState state, String location) {
        StoreEvent event =
                new StoreEvent(
                        SEQUENCE.incrementAndGet(),
                        storageInstance,
                        ATTEMPT.get(),
                        state.getJobId(),
                        state.getPipelineId(),
                        state.getCheckpointId(),
                        location,
                        fingerprint(state.getStates()),
                        state.getStates() == null ? 0 : state.getStates().length,
                        System.currentTimeMillis());
        STORE_EVENTS.add(event);
        holdIfRequested(event);
    }

    /**
     * Records one takeover read: a {@code getLatestCheckpointByJobIdAndPipelineId} call, or a
     * strict {@code readV1Checkpoint} of a candidate by the dual-format restore reader.
     */
    static void recordTakeoverRead(
            long storageInstance, String jobId, String pipelineId, PipelineState state) {
        TAKEOVER_READS.add(
                new TakeoverRead(
                        SEQUENCE.incrementAndGet(),
                        storageInstance,
                        ATTEMPT.get(),
                        jobId,
                        pipelineId,
                        state == null ? -1L : state.getCheckpointId(),
                        state == null ? NO_FINGERPRINT : fingerprint(state.getStates()),
                        System.currentTimeMillis()));
    }

    /**
     * Holds the next successful store of {@code attempt} at its publication boundary: the delegate
     * has written the bytes and the event is recorded, but the storing call does not return until
     * {@link #releaseHeldStore()} (or the guard timeout). The engine completes checkpoints
     * sequentially under the coordinator lock, so no later store can be published while the hold is
     * in place; the expected write is therefore fixed when {@link #heldStore()} reports it.
     *
     * @param attempt an epoch returned by {@link #beginAttempt()}
     */
    public static void holdNextStoreOfAttempt(long attempt) {
        if (attempt == NO_ATTEMPT) {
            throw new IllegalArgumentException(
                    "A hold needs an attempt epoch started with beginAttempt(), but got "
                            + attempt);
        }
        HELD_EVENT.set(null);
        HELD_LATCH.set(null);
        HELD_ATTEMPT.set(attempt);
    }

    /** The held write, or {@code null} while the hold has not been triggered yet. */
    public static StoreEvent heldStore() {
        return HELD_EVENT.get();
    }

    /** Releases a taken or pending hold. Safe to call repeatedly and from teardown. */
    public static void releaseHeldStore() {
        HELD_ATTEMPT.set(NO_ATTEMPT);
        CountDownLatch latch = HELD_LATCH.getAndSet(null);
        if (latch != null) {
            latch.countDown();
        }
    }

    private static void holdIfRequested(StoreEvent event) {
        long heldAttempt = HELD_ATTEMPT.get();
        if (heldAttempt == NO_ATTEMPT || heldAttempt != event.getAttempt()) {
            return;
        }
        CountDownLatch latch = new CountDownLatch(1);
        HELD_LATCH.set(latch);
        if (!HELD_EVENT.compareAndSet(null, event)) {
            HELD_LATCH.compareAndSet(latch, null);
            return;
        }
        try {
            latch.await(STORE_HOLD_TIMEOUT_MILLIS, TimeUnit.MILLISECONDS);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
    }

    public static List<StoreEvent> storeEvents() {
        return new ArrayList<>(STORE_EVENTS);
    }

    public static List<TakeoverRead> takeoverReads() {
        return new ArrayList<>(TAKEOVER_READS);
    }

    /**
     * Fingerprints the exact serialized checkpoint state. Two attempts that stored the same
     * checkpoint id produce different bytes, so the fingerprint distinguishes the lineage of a
     * stored state even when the ids are equal.
     */
    static String fingerprint(byte[] states) {
        if (states == null) {
            return NO_FINGERPRINT;
        }
        MessageDigest digest;
        try {
            digest = MessageDigest.getInstance("SHA-256");
        } catch (NoSuchAlgorithmException e) {
            throw new IllegalStateException("SHA-256 must be available to fingerprint states", e);
        }
        byte[] hash = digest.digest(states);
        StringBuilder builder = new StringBuilder(hash.length * 2);
        for (byte b : hash) {
            builder.append(Character.forDigit((b >> 4) & 0xF, 16));
            builder.append(Character.forDigit(b & 0xF, 16));
        }
        return builder.toString();
    }

    /** One successful {@code storeCheckPoint} call, recorded after the delegate returned. */
    public static final class StoreEvent {

        private final long sequence;
        private final long storageInstance;
        private final long attempt;
        private final String jobId;
        private final int pipelineId;
        private final long checkpointId;
        private final String location;
        private final String stateFingerprint;
        private final int stateSize;
        private final long recordedAtMillis;

        private StoreEvent(
                long sequence,
                long storageInstance,
                long attempt,
                String jobId,
                int pipelineId,
                long checkpointId,
                String location,
                String stateFingerprint,
                int stateSize,
                long recordedAtMillis) {
            this.sequence = sequence;
            this.storageInstance = storageInstance;
            this.attempt = attempt;
            this.jobId = jobId;
            this.pipelineId = pipelineId;
            this.checkpointId = checkpointId;
            this.location = location;
            this.stateFingerprint = stateFingerprint;
            this.stateSize = stateSize;
            this.recordedAtMillis = recordedAtMillis;
        }

        public long getSequence() {
            return sequence;
        }

        public long getStorageInstance() {
            return storageInstance;
        }

        public long getAttempt() {
            return attempt;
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

        /** The location the real delegate returned for this write. */
        public String getLocation() {
            return location;
        }

        /** Fingerprint of the serialized state this write stored. */
        public String getStateFingerprint() {
            return stateFingerprint;
        }

        public int getStateSize() {
            return stateSize;
        }

        public long getRecordedAtMillis() {
            return recordedAtMillis;
        }

        @Override
        public String toString() {
            return "store#"
                    + sequence
                    + "{attempt="
                    + attempt
                    + ", storage="
                    + storageInstance
                    + ", job="
                    + jobId
                    + ", pipeline="
                    + pipelineId
                    + ", checkpoint="
                    + checkpointId
                    + ", bytes="
                    + stateSize
                    + ", fingerprint="
                    + stateFingerprint
                    + ", location="
                    + location
                    + ", at="
                    + recordedAtMillis
                    + '}';
        }
    }

    /** One takeover read (getter call or strict v1 candidate read) and the state it returned. */
    public static final class TakeoverRead {

        private final long sequence;
        private final long storageInstance;
        private final long attempt;
        private final String jobId;
        private final String pipelineId;
        private final long checkpointId;
        private final String stateFingerprint;
        private final long recordedAtMillis;

        private TakeoverRead(
                long sequence,
                long storageInstance,
                long attempt,
                String jobId,
                String pipelineId,
                long checkpointId,
                String stateFingerprint,
                long recordedAtMillis) {
            this.sequence = sequence;
            this.storageInstance = storageInstance;
            this.attempt = attempt;
            this.jobId = jobId;
            this.pipelineId = pipelineId;
            this.checkpointId = checkpointId;
            this.stateFingerprint = stateFingerprint;
            this.recordedAtMillis = recordedAtMillis;
        }

        public long getSequence() {
            return sequence;
        }

        public long getStorageInstance() {
            return storageInstance;
        }

        /** The attempt that was active when the read happened. */
        public long getAttempt() {
            return attempt;
        }

        public String getJobId() {
            return jobId;
        }

        public String getPipelineId() {
            return pipelineId;
        }

        /** The checkpoint id of the selected state, or {@code -1} when nothing was selected. */
        public long getCheckpointId() {
            return checkpointId;
        }

        /** Fingerprint of the selected state, used to identify which write was selected. */
        public String getStateFingerprint() {
            return stateFingerprint;
        }

        public long getRecordedAtMillis() {
            return recordedAtMillis;
        }

        @Override
        public String toString() {
            return "takeoverRead#"
                    + sequence
                    + "{attempt="
                    + attempt
                    + ", storage="
                    + storageInstance
                    + ", job="
                    + jobId
                    + ", pipeline="
                    + pipelineId
                    + ", checkpoint="
                    + checkpointId
                    + ", fingerprint="
                    + stateFingerprint
                    + ", at="
                    + recordedAtMillis
                    + '}';
        }
    }

    /** Describes the recorded stores and takeover reads, for assertion messages. */
    public static String describe() {
        return "stores=" + storeEvents() + ", takeoverReads=" + takeoverReads();
    }
}
