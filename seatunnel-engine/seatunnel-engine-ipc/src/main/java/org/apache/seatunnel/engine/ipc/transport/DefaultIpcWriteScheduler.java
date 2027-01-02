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

package org.apache.seatunnel.engine.ipc.transport;

import org.apache.seatunnel.engine.ipc.codec.SchedulableFrame;

import java.util.ArrayDeque;
import java.util.function.Consumer;

/**
 * Per-channel FIFO queues. Alternate when both are ready so priority bursts cannot starve normal
 * frames. A priority frame inserted between segments does not change the next boundary's turn.
 * Local keys are accepted but do not constrain this policy.
 */
public final class DefaultIpcWriteScheduler implements IpcWriteScheduler<Object> {
    private final ArrayDeque<SchedulableFrame<Object>> normal = new ArrayDeque<>();
    private final ArrayDeque<SchedulableFrame<Object>> priority = new ArrayDeque<>();
    private boolean lastWasPriority;

    @Override
    public Class<Object> orderingKeyType() {
        return Object.class;
    }

    @Override
    public void offer(SchedulableFrame<Object> frame) {
        (frame.isPriority() ? priority : normal).addLast(frame);
    }

    @Override
    public SchedulableFrame<Object> poll() {
        if (normal.isEmpty() && priority.isEmpty()) {
            return null;
        }
        lastWasPriority = !priority.isEmpty() && (!lastWasPriority || normal.isEmpty());
        return lastWasPriority ? priority.removeFirst() : normal.removeFirst();
    }

    @Override
    public SchedulableFrame<Object> pollInterleaved(SchedulableFrame<Object> current) {
        return priority.pollFirst();
    }

    @Override
    public void drain(Consumer<? super SchedulableFrame<Object>> discard) {
        normal.forEach(discard);
        priority.forEach(discard);
        normal.clear();
        priority.clear();
    }
}
