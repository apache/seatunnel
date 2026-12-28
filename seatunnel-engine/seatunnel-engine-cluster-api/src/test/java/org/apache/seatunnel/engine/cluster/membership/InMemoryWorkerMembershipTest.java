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

package org.apache.seatunnel.engine.cluster.membership;

import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CopyOnWriteArrayList;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

class InMemoryWorkerMembershipTest {

    private static final WorkerMember WORKER =
            new WorkerMember("worker-1", "127.0.0.1:5802", "process-1");

    @Test
    void joiningAndLeavingNotifiesListeners() {
        InMemoryWorkerMembership membership = new InMemoryWorkerMembership();
        RecordingListener listener = new RecordingListener();
        membership.addListener(listener);

        assertTrue(membership.join(WORKER));
        membership.leave("worker-1", "exit code 137");

        assertTrue(membership.members().isEmpty());
        assertFalse(membership.member("worker-1").isPresent());
        assertEquals(List.of("joined:" + WORKER), listener.events.subList(0, 1));
        assertEquals("left:" + WORKER + ":exit code 137", listener.events.get(1));
    }

    @Test
    void rejoiningTheSameProcessIsIdempotent() {
        InMemoryWorkerMembership membership = new InMemoryWorkerMembership();
        RecordingListener listener = new RecordingListener();
        membership.addListener(listener);

        membership.join(WORKER);

        assertFalse(membership.join(WORKER));
        assertEquals(1, listener.events.size());
    }

    @Test
    void aNewProcessReplacesTheOldProcessImmediately() {
        InMemoryWorkerMembership membership = new InMemoryWorkerMembership();
        RecordingListener listener = new RecordingListener();
        membership.addListener(listener);
        membership.join(WORKER);

        WorkerMember restarted = new WorkerMember("worker-1", "127.0.0.1:5802", "process-2");
        assertTrue(membership.join(restarted));

        assertEquals(3, listener.events.size());
        assertTrue(listener.events.get(1).startsWith("left:" + WORKER));
        assertEquals("joined:" + restarted, listener.events.get(2));
        assertEquals(restarted, membership.member("worker-1").orElseThrow());
    }

    @Test
    void removingAListenerStopsNotifications() {
        InMemoryWorkerMembership membership = new InMemoryWorkerMembership();
        RecordingListener listener = new RecordingListener();
        membership.addListener(listener);

        assertTrue(membership.removeListener(listener));
        assertFalse(membership.removeListener(listener));
        membership.join(WORKER);

        assertTrue(listener.events.isEmpty());
        assertEquals(1, membership.members().size());
    }

    @Test
    void membersIsASnapshot() {
        InMemoryWorkerMembership membership = new InMemoryWorkerMembership();
        membership.join(WORKER);

        List<WorkerMember> snapshot = new ArrayList<>(membership.members());
        membership.leave("worker-1", "left");

        assertEquals(List.of(WORKER), snapshot);
    }

    private static final class RecordingListener implements WorkerMembershipListener {
        private final List<String> events = new CopyOnWriteArrayList<>();

        @Override
        public void onWorkerJoined(WorkerMember member) {
            events.add("joined:" + member);
        }

        @Override
        public void onWorkerLeft(WorkerMember member, String reason) {
            events.add("left:" + member + ":" + reason);
        }
    }
}
