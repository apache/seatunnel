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

package org.apache.seatunnel.engine.server.task.source;

import org.apache.seatunnel.engine.common.config.server.ManagedSourceRuntimeConfig;

import org.junit.jupiter.api.Test;

import java.util.concurrent.atomic.AtomicInteger;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

class SourceEventGatewayTest {
    @Test
    void largeDispatchDoesNotEncodeAheadOrLetControlOvertakeTheLedger() {
        ManagedSourceRuntimeConfig config = new ManagedSourceRuntimeConfig();
        ManagedSourceMemoryBudget budget =
                new ManagedSourceMemoryBudget(config.getWorkerMailboxMaxBytes());
        SourceEventGateway.Usage usage = new SourceEventGateway.Usage();
        SourceEventGateway<SourceCommandEnvelope> gateway =
                new SourceEventGateway<>(config, budget, usage, command -> command);
        AtomicInteger encodes = new AtomicInteger();
        for (int i = 1; i <= 16; i++) {
            int index = i;
            gateway.enqueueAssignment(
                    () -> {
                        encodes.incrementAndGet();
                        return command(index, SourceCommandKind.ASSIGN_SPLITS);
                    });
        }
        gateway.enqueue(command(17, SourceCommandKind.NO_MORE_SPLITS));
        gateway.enqueue(command(18, SourceCommandKind.BARRIER));
        assertEquals(0, encodes.get());
        for (int i = 1; i <= 18; i++) {
            SourceCommandEnvelope next = gateway.poll();
            assertEquals(i, next.getSenderSequence());
            assertNull(gateway.poll());
            assertEquals(Math.min(i, 16), encodes.get());
            assertTrue(usage.bytes <= config.getReaderMailboxMaxBytes());
            assertEquals(usage.bytes, budget.getUsedBytes());
            gateway.complete(next);
        }
        assertEquals(0, budget.getUsedBytes());
        gateway.enqueueAssignment(() -> command(19, SourceCommandKind.ASSIGN_SPLITS));
        gateway.enqueue(command(20, SourceCommandKind.BARRIER));
        gateway.poll();
        gateway.close();
        assertEquals(0, budget.getUsedBytes());
        assertEquals(0, usage.commands);
        assertNull(gateway.poll());
    }

    private static SourceCommandEnvelope command(long sequence, SourceCommandKind kind) {
        return SourceCommandEnvelope.create(
                1L,
                2L,
                "epoch",
                "sender-attempt",
                "target-attempt",
                sequence,
                kind,
                SourceCommandDurability.CHECKPOINT_COUPLED,
                SourceCommandCodec.PAYLOAD_VERSION,
                SourceCommandCodec.EMPTY_CODEC,
                "",
                0,
                1,
                new byte[kind == SourceCommandKind.ASSIGN_SPLITS ? 480 * 1024 : 0]);
    }
}
