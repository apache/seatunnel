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
import static org.junit.jupiter.api.Assertions.assertNotSame;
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
        IpcSettings small = builder.maxMessageBytes(64).segmentBytes(SEGMENT).build();
        assertEquals(64, small.maxQueuedBytes);
        IpcSettings larger = builder.maxQueuedBytes(256).maxMessageBytes(128).build();
        assertEquals(256, larger.maxQueuedBytes);
        assertEquals(64, small.maxMessageBytes);
    }

    @Test
    void eachBuildSnapshotsThePriorityTypes() {
        AtomicInteger selected = new AtomicInteger(255);
        AtomicInteger evaluations = new AtomicInteger();
        IpcSettings.Builder builder =
                IpcSettings.builder()
                        .priorityTypes(
                                type -> {
                                    evaluations.incrementAndGet();
                                    return type == selected.get();
                                });
        IpcSettings first = builder.build();
        IpcFramingProfile snapshot = first.framingProfile();
        selected.set(0);
        IpcSettings second = builder.build();

        assertSame(snapshot, first.framingProfile());
        assertNotSame(snapshot, second.framingProfile());
        assertEquals(TrafficClass.PRIORITY, first.trafficClass(255));
        assertEquals(TrafficClass.NORMAL, first.trafficClass(0));
        assertEquals(TrafficClass.NORMAL, second.trafficClass(255));
        assertEquals(TrafficClass.PRIORITY, second.trafficClass(0));
        assertEquals(2 * 256, evaluations.get());
    }

    @Test
    void builderRejectsInvalidLimitsAndMissingClassifier() {
        for (IpcSettings.Builder invalid :
                List.of(
                        IpcSettings.builder().segmentBytes(0),
                        IpcSettings.builder().maxMessageBytes(1),
                        IpcSettings.builder().maxPending(0),
                        IpcSettings.builder().maxInterleavedFrames(0),
                        IpcSettings.builder().maxQueuedBytes(0))) {
            assertThrows(IllegalArgumentException.class, invalid::build);
        }
        assertThrows(NullPointerException.class, () -> IpcSettings.builder().priorityTypes(null));
    }
}
