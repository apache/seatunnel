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

package org.apache.seatunnel.engine.server.process.ipc;

import org.apache.seatunnel.engine.server.process.ipc.PendingRequests.TrafficClass;

import java.io.DataOutputStream;
import java.io.IOException;
import java.io.OutputStream;
import java.util.ArrayDeque;
import java.util.HashMap;
import java.util.Map;
import java.util.function.Consumer;

/**
 * A single writer retains the data cursor. Small independent messages may pass at page boundaries.
 */
final class IpcWriter implements AutoCloseable {
    private static final int MAX_QUEUED = 4 * JobProcessChannel.MAX_PENDING;
    private final DataOutputStream output;
    private final Consumer<Throwable> disconnect;
    private final ArrayDeque<IpcFrame> urgent = new ArrayDeque<>();
    private final ArrayDeque<IpcFrame> controls = new ArrayDeque<>();
    private final ArrayDeque<IpcFrame> data = new ArrayDeque<>();
    private final Map<Object, ArrayDeque<IpcFrame>> ordered = new HashMap<>();
    private Thread worker;
    private boolean closed;
    private int burst;
    private int checkpointBurst;
    private boolean preferControl;

    IpcWriter(OutputStream output, Consumer<Throwable> disconnect) {
        this.output = new DataOutputStream(output);
        this.disconnect = disconnect;
    }

    synchronized boolean offer(IpcFrame frame, TrafficClass traffic, Object key) {
        if (closed || urgent.size() + controls.size() + data.size() >= MAX_QUEUED) {
            return false;
        }
        if (key != null) {
            frame.orderingKey = key;
            ordered.computeIfAbsent(key, ignored -> new ArrayDeque<>()).addLast(frame);
        }
        if (traffic == TrafficClass.LEASE || traffic == TrafficClass.CONTROL) {
            urgent.addLast(frame);
        } else if (traffic == TrafficClass.STATUS || traffic == TrafficClass.NOTICE) {
            controls.addLast(frame);
        } else {
            frame.checkpoint = traffic == TrafficClass.CHECKPOINT;
            data.addLast(frame);
        }
        if (worker == null) {
            worker = JobProcessChannel.daemon(this::writeLoop, "job-ipc-writer");
            worker.start();
        }
        notifyAll();
        return true;
    }

    private synchronized IpcFrame next() throws InterruptedException {
        while (!closed) {
            if (!data.isEmpty() && (burst >= 8 || (urgent.isEmpty() && controls.isEmpty()))) {
                burst = 0;
                if (checkpointBurst < 4) {
                    var frames = data.iterator();
                    while (frames.hasNext()) {
                        IpcFrame frame = frames.next();
                        if (frame.checkpoint && isHead(frame)) {
                            frames.remove();
                            checkpointBurst++;
                            return frame;
                        }
                    }
                }
                checkpointBurst = 0;
                return data.removeFirst();
            }
            if (!urgent.isEmpty() || !controls.isEmpty()) {
                burst++;
                preferControl = !preferControl;
                return !controls.isEmpty() && (preferControl || urgent.isEmpty())
                        ? controls.removeFirst()
                        : urgent.removeFirst();
            }
            wait();
        }
        return null;
    }

    private boolean isHead(IpcFrame frame) {
        return frame.orderingKey == null || ordered.get(frame.orderingKey).peekFirst() == frame;
    }

    private synchronized IpcFrame small() {
        preferControl = !preferControl;
        if (preferControl && !controls.isEmpty()) {
            return controls.removeFirst();
        }
        var frames = data.iterator();
        while (frames.hasNext()) {
            IpcFrame frame = frames.next();
            if (frame.size() <= IpcFrame.PAGE && isHead(frame)) {
                frames.remove();
                return frame;
            }
        }
        return controls.pollFirst();
    }

    private void writeLoop() {
        try {
            IpcFrame frame;
            while ((frame = next()) != null) {
                write(frame);
                output.flush();
            }
        } catch (Throwable failure) {
            disconnect.accept(failure);
        }
    }

    private void write(IpcFrame frame) throws IOException {
        output.writeInt(frame.size());
        frame.writeTo(output, this::boundary);
        if (frame.orderingKey != null) {
            synchronized (this) {
                if (closed) {
                    return;
                }
                var lane = ordered.get(frame.orderingKey);
                lane.removeFirst();
                if (lane.isEmpty()) {
                    ordered.remove(frame.orderingKey);
                }
            }
        }
    }

    /** A zero length resumes the interrupted message. No nested large frames or page ACKs. */
    private void boundary() throws IOException {
        IpcFrame first;
        synchronized (this) {
            first = urgent.pollFirst();
        }
        IpcFrame second = small();
        if (first != null) {
            write(first);
        }
        if (second != null) {
            write(second);
        }
        output.writeInt(0);
        if (first != null || second != null) {
            output.flush();
        }
    }

    @Override
    public synchronized void close() {
        closed = true;
        data.clear();
        urgent.clear();
        controls.clear();
        ordered.clear();
        if (worker != null && worker != Thread.currentThread()) {
            worker.interrupt();
        }
    }
}
