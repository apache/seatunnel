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

package org.apache.seatunnel.engine.ipc;

import org.apache.seatunnel.engine.ipc.base.AbstractIpcTest;
import org.apache.seatunnel.engine.ipc.flow.TrafficClass;
import org.apache.seatunnel.engine.ipc.protocol.IpcFramingProfile;

import org.junit.jupiter.api.Test;

import java.util.List;
import java.util.concurrent.atomic.AtomicInteger;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;

class IpcSettingsTest extends AbstractIpcTest {
    @Test
    void defaultQueueBudgetFollowsTheMessageLimitUntilExplicitlySet() {
        IpcSettings.Builder builder = IpcSettings.builder();
        IpcSettings defaults = builder.build();
        assertEquals(64 * 1024, defaults.framingProfile().segmentBytes);
        assertEquals(64 * 1024 * 1024, defaults.maxMessageBytes);
        assertEquals(defaults.maxMessageBytes, defaults.maxQueuedBytes);
        assertEquals(4, defaults.maxPending);
        assertEquals(1, defaults.framingProfile().maxInterleavedFrames);
        assertEquals(TrafficClass.NORMAL, defaults.trafficClass(PRIORITY));

        // Set the smaller message limit first. Only the final combination needs to be valid.
        IpcSettings small =
                builder.maxMessageBytes(64).framingProfile(SETTINGS.framingProfile()).build();
        assertEquals(64, small.maxQueuedBytes);
        IpcSettings larger = builder.maxQueuedBytes(256).maxMessageBytes(128).build();
        assertEquals(256, larger.maxQueuedBytes);
        assertEquals(64, small.maxMessageBytes);
    }

    @Test
    void localLimitsCanDifferWithoutRebuildingTheFramingProfile() {
        IpcFramingProfile profile =
                priorityProfileBuilder().segmentBytes(SEGMENT).maxInterleavedFrames(2).build();
        IpcSettings.Builder builder = IpcSettings.builder().framingProfile(profile);
        IpcSettings sender = builder.maxMessageBytes(64).maxPending(4).build();
        IpcSettings receiver = builder.maxMessageBytes(128).maxPending(1).build();

        assertSame(profile, sender.framingProfile());
        assertSame(profile, receiver.framingProfile());
        assertEquals(64, sender.maxQueuedBytes);
        assertEquals(128, receiver.maxQueuedBytes);
        assertEquals(4, sender.maxPending);
        assertEquals(1, receiver.maxPending);
    }

    @Test
    void onlyBuildingAProfileEvaluatesTheClassifier() {
        AtomicInteger selected = new AtomicInteger(255);
        AtomicInteger evaluations = new AtomicInteger();
        IpcFramingProfile.Builder profiles =
                IpcFramingProfile.builder()
                        .priorityTypes(
                                type -> {
                                    evaluations.incrementAndGet();
                                    return type == selected.get();
                                });
        IpcFramingProfile snapshot = profiles.build();
        selected.set(0);
        IpcSettings.Builder builder = IpcSettings.builder().framingProfile(snapshot);
        IpcSettings first = builder.build();
        assertEquals(256, evaluations.get());
        IpcFramingProfile updated = profiles.build();
        IpcSettings second = builder.framingProfile(updated).build();

        assertSame(snapshot, first.framingProfile());
        assertSame(updated, second.framingProfile());
        assertEquals(TrafficClass.PRIORITY, first.trafficClass(255));
        assertEquals(TrafficClass.NORMAL, first.trafficClass(0));
        assertEquals(TrafficClass.NORMAL, second.trafficClass(255));
        assertEquals(TrafficClass.PRIORITY, second.trafficClass(0));
        assertEquals(2 * 256, evaluations.get());
    }

    @Test
    void builderRejectsInvalidLocalLimitsAndNullProfile() {
        for (IpcSettings.Builder invalid :
                List.of(
                        IpcSettings.builder().maxMessageBytes(1),
                        IpcSettings.builder().maxPending(0),
                        IpcSettings.builder().maxQueuedBytes(0))) {
            assertThrows(IllegalArgumentException.class, invalid::build);
        }
        assertThrows(NullPointerException.class, () -> IpcSettings.builder().framingProfile(null));
    }
}
