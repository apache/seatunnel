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

package org.apache.seatunnel.engine.e2e.savepointdedupe;

import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

import java.util.concurrent.TimeUnit;

/**
 * Unit-level regression for the epoch handoff of {@link SavepointDedupeGate}.
 *
 * <p>{@code DuplicateSavepointIT} exercises the gate against a real cluster, but it cannot
 * deterministically park a successor hold behind the observer. The interleaving that matters here
 * is timing-only: the test releases a periodic hold and re-arms the gate, the next barrier takes
 * that arm and parks as the successor epoch before the test thread gets control back. Acknowledging
 * the released epoch must not depend on the gate being globally idle, otherwise the caller times
 * out on a healthy fixture and never reaches {@code awaitHeld} to release the parked successor.
 */
class SavepointDedupeGateTest {

    private static final long TIMEOUT_SECONDS = 10L;

    @Test
    void acknowledgesReleasedEpochWhileSuccessorHoldIsParked() throws Exception {
        String key = "savepoint-dedupe-gate-test-" + System.nanoTime();
        SavepointDedupeGate.Window gate = SavepointDedupeGate.window(key);

        gate.armNextSnapshotHold();
        Thread periodic = new Thread(() -> gate.onSnapshot(1L, "rows=1"), "periodic-barrier");
        periodic.start();
        Assertions.assertTrue(
                awaitEpoch(gate, 1),
                "the periodic barrier must park as epoch 1, hold epoch: " + gate.holdEpoch());

        // Release the observed hold and arm the successor in one handoff, exactly as the IT does.
        gate.releaseAndRearmNextHold(1);

        // The savepoint barrier arrives immediately and parks as the successor epoch while the
        // observer (this thread) is still between the release and the acknowledgment.
        Thread savepoint = new Thread(() -> gate.onSnapshot(2L, "rows=1"), "savepoint-barrier");
        savepoint.start();
        Assertions.assertTrue(
                awaitEpoch(gate, 2),
                "the savepoint barrier must park as epoch 2, hold epoch: " + gate.holdEpoch());
        Assertions.assertTrue(
                gate.isHolding(), "the successor hold must still be parked behind the observer");

        Assertions.assertTrue(
                gate.awaitHoldReturned(1, TIMEOUT_SECONDS, TimeUnit.SECONDS),
                "the released epoch 1 must be acknowledged even though epoch 2 is parked");

        gate.releaseHeldSnapshot();
        Assertions.assertTrue(
                gate.awaitHoldReturned(2, TIMEOUT_SECONDS, TimeUnit.SECONDS),
                "the successor hold must return once it is released");
        periodic.join(TimeUnit.SECONDS.toMillis(TIMEOUT_SECONDS));
        savepoint.join(TimeUnit.SECONDS.toMillis(TIMEOUT_SECONDS));
        Assertions.assertFalse(periodic.isAlive(), "the periodic barrier thread must finish");
        Assertions.assertFalse(savepoint.isAlive(), "the savepoint barrier thread must finish");
        Assertions.assertEquals(2, gate.holdEpoch(), "both holds must have been observed");
        Assertions.assertEquals(2L, gate.heldCheckpointId(), "the successor hold is the savepoint");
        Assertions.assertEquals(
                2, gate.snapshotCallIds().size(), gate.snapshotCallIds().toString());
        SavepointDedupeGate.reset(key);
    }

    private static boolean awaitEpoch(SavepointDedupeGate.Window gate, int epoch) {
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(TIMEOUT_SECONDS);
        while (System.nanoTime() < deadline) {
            if (gate.holdEpoch() >= epoch && gate.isHolding()) {
                return true;
            }
            try {
                Thread.sleep(5L);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                return false;
            }
        }
        return false;
    }
}
