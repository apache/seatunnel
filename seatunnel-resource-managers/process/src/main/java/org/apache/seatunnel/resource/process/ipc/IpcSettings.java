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

package org.apache.seatunnel.resource.process.ipc;

import org.apache.seatunnel.engine.common.config.EngineConfig;
import org.apache.seatunnel.engine.common.config.server.JobProcessIpcConfig;
import org.apache.seatunnel.resource.process.ipc.protocol.TrafficClass;

import lombok.AccessLevel;
import lombok.Builder;
import lombok.Value;
import lombok.experimental.Accessors;

import java.io.DataInput;
import java.io.DataOutput;
import java.io.IOException;

/**
 * One immutable channel plan shared by both endpoints. A worker resolves it before reserving
 * capacity and passes the effective limits over the bootstrap pipe, before either codec starts.
 */
@Value
@Accessors(fluent = true)
@Builder(access = AccessLevel.PRIVATE)
public class IpcSettings {
    private static final int MIB = 1024 * 1024;
    // Renewals never borrow bytes from a possibly saturated control window.
    private static final int LEASE_BYTES = 64 * 1024;

    int maxMessageBytes;
    int segmentBytes;
    int ordinaryBytes;
    int checkpointBytes;
    int controlBytes;
    int maxPending;
    int reservedControl;
    int reservedCheckpoint;
    int requestTimeoutMs;
    int checkpointWaitMs;
    int handlerThreads;
    int checkpointHandlerThreads;
    int splitConcurrency;
    int barrierConcurrency;
    int callbackConcurrency;
    int lifecycleConcurrency;
    double pendingRatio;
    double byteRatio;

    /** Unconstrained default channel for standalone codec and transport users. */
    public static IpcSettings defaults() {
        return Defaults.INSTANCE;
    }

    private static final class Defaults {
        static final IpcSettings INSTANCE =
                resolve(new EngineConfig(), Long.MAX_VALUE, 1, Long.MAX_VALUE);
    }

    /**
     * Divide the worker pool among its effective process slots. Both endpoints use the smaller of a
     * worker share and the requested child heap allowance. Scale down the configured windows
     * together, preserving their proportions and the independent lease window.
     */
    public static IpcSettings resolve(
            EngineConfig config,
            long workerHeapBytes,
            int effectiveProcesses,
            long childHeapBytes) {
        JobProcessIpcConfig ipc = config.getJobProcessIpcConfig();
        require(
                workerHeapBytes > 0 && childHeapBytes > 0 && effectiveProcesses > 0,
                "IPC requires positive heaps and process capacity");
        require(
                ratio(ipc.getHeapRatio()) && ratio(ipc.getChildHeapRatio()),
                "heap-ratio and child-heap-ratio must be in (0, 1]");
        long workerShare = (long) (workerHeapBytes * ipc.getHeapRatio()) / effectiveProcesses;
        long childShare = (long) (childHeapBytes * ipc.getChildHeapRatio());

        int ordinary = ipc.getOrdinaryInflightMb();
        int checkpoint = ipc.getCheckpointInflightMb();
        int control = ipc.getControlInflightMb();
        int message = ipc.getMaxMessageSizeMb();
        require(
                ordinary > 0
                        && checkpoint > 0
                        && control > 0
                        && (long) ordinary + checkpoint + control < 2048,
                "IPC inflight windows must be positive and total less than 2048 MiB");
        require(
                message > 0 && message <= Math.max(ordinary, Math.max(checkpoint, control)),
                "max-message-size-mb must fit at least one IPC inflight window");
        require(
                ipc.getSegmentSizeKb() > 0 && ipc.getSegmentSizeKb() <= 1024,
                "segment-size-kb must be between 1 and 1024");
        long available = Math.min(workerShare, childShare) / 2 - LEASE_BYTES;
        int unit =
                (int)
                        Math.min(
                                MIB,
                                Math.max(0, available)
                                        / (ordinary + checkpoint + control + message));
        int maxBytes = unit * message;
        require(maxBytes >= MIB, "Insufficient worker or child heap for a 1 MiB IPC frame");

        // Keep spare handler threads for the nested assignment and reader callback. A barrier can
        // hold a serialized frame, a reader snapshot and a nested acknowledgement simultaneously.
        long barrierSlots =
                (long) ipc.getHandlerThreads()
                        - ipc.getReservedNestedHandlers()
                        - ipc.getMaxConcurrentSplitRequests()
                        - ipc.getMaxConcurrentLifecycleRequests();
        require(
                ipc.getReservedNestedHandlers() > 0 && barrierSlots > 0,
                "handler-threads must leave room for barriers after split, lifecycle and nested calls");
        long heapSlots = Math.max(1, childHeapBytes / (3L * maxBytes));
        return builder()
                .maxMessageBytes(maxBytes)
                .segmentBytes(ipc.getSegmentSizeKb() * 1024)
                .ordinaryBytes(unit * ordinary)
                .checkpointBytes(unit * checkpoint)
                .controlBytes(unit * control)
                .maxPending(ipc.getMaxPendingRequests())
                .reservedControl(ipc.getReservedControlRequests())
                .reservedCheckpoint(ipc.getReservedCheckpointRequests())
                .requestTimeoutMs(ipc.getRequestTimeoutMs())
                .checkpointWaitMs(ipc.getCheckpointByteWaitTimeoutMs())
                .handlerThreads(ipc.getHandlerThreads())
                .checkpointHandlerThreads(ipc.getCheckpointHandlerThreads())
                .splitConcurrency(ipc.getMaxConcurrentSplitRequests())
                .barrierConcurrency(
                        (int)
                                Math.min(
                                        ipc.getMaxConcurrentBarriers(),
                                        Math.min(barrierSlots, heapSlots)))
                .callbackConcurrency(
                        Math.min(
                                ipc.getMaxConcurrentCheckpointCallbacks(),
                                ipc.getReservedCheckpointRequests()))
                .lifecycleConcurrency(ipc.getMaxConcurrentLifecycleRequests())
                .pendingRatio(config.getWorkerLoadMaxIpcPendingRatio())
                .byteRatio(config.getWorkerLoadMaxIpcByteUsage())
                .build()
                .validated();
    }

    private static boolean ratio(double value) {
        return value > 0 && value <= 1;
    }

    private static void require(boolean valid, String message) {
        if (!valid) {
            throw new IllegalArgumentException(message);
        }
    }

    private IpcSettings validated() {
        require(
                maxMessageBytes >= MIB
                        && segmentBytes >= 1024
                        && segmentBytes <= MIB
                        && ordinaryBytes > 0
                        && checkpointBytes > 0
                        && controlBytes > 0
                        && (long) ordinaryBytes + checkpointBytes + controlBytes + LEASE_BYTES
                                <= Integer.MAX_VALUE,
                "Invalid IPC frame or byte windows");
        require(
                reservedControl >= 2
                        && reservedCheckpoint > 0
                        && maxPending <= 65536
                        && maxPending > (long) reservedControl + reservedCheckpoint,
                "max-pending-requests must exceed the reserved windows and be <= 65536; reserve at least two control and one checkpoint requests");
        require(
                requestTimeoutMs > 0
                        && checkpointWaitMs > 0
                        && checkpointWaitMs < nestedTimeoutMs(),
                "checkpoint-byte-wait-timeout-ms must be positive and shorter than the nested request timeout");
        require(
                splitConcurrency > 0
                        && barrierConcurrency > 0
                        && lifecycleConcurrency > 0
                        && callbackConcurrency > 0
                        && callbackConcurrency <= reservedCheckpoint
                        && (long) splitConcurrency + barrierConcurrency + lifecycleConcurrency
                                < handlerThreads
                        && checkpointHandlerThreads > 0,
                "Invalid IPC handler or task concurrency limits");
        require(
                ratio(byteRatio) && ratio(pendingRatio),
                "IPC pressure thresholds must be in (0, 1]");
        return this;
    }

    /** A nested RPC must have time to return its failure to the outer caller. */
    public int nestedTimeoutMs() {
        return requestTimeoutMs - Math.min(5000, Math.max(1, requestTimeoutMs / 10));
    }

    public int windowBytes(TrafficClass traffic) {
        switch (traffic) {
            case ORDINARY:
                return ordinaryBytes;
            case CHECKPOINT:
                return checkpointBytes;
            case CONTROL:
                return controlBytes;
            case LEASE:
                return LEASE_BYTES;
            default:
                throw new IllegalArgumentException("Unknown IPC traffic class " + traffic);
        }
    }

    public int inboundLimit() {
        return ordinaryBytes + checkpointBytes + controlBytes + LEASE_BYTES;
    }

    /** A renewal can be inserted at any payload boundary and must fit in one segment. */
    public int frameLimit(TrafficClass traffic) {
        int limit = Math.min(maxMessageBytes, windowBytes(traffic));
        return traffic == TrafficClass.LEASE ? Math.min(limit, segmentBytes) : limit;
    }

    /** Charge both directions and one extra encoding/decoding frame per direction. */
    public long chargeBytes() {
        return 2L * (inboundLimit() + (long) maxMessageBytes);
    }

    /** Only resolved limits cross the bootstrap pipe. Keep the order aligned with read(). */
    public void write(DataOutput out) throws IOException {
        out.writeInt(maxMessageBytes);
        out.writeInt(segmentBytes);
        out.writeInt(ordinaryBytes);
        out.writeInt(checkpointBytes);
        out.writeInt(controlBytes);
        out.writeInt(maxPending);
        out.writeInt(reservedControl);
        out.writeInt(reservedCheckpoint);
        out.writeInt(requestTimeoutMs);
        out.writeInt(checkpointWaitMs);
        out.writeInt(handlerThreads);
        out.writeInt(checkpointHandlerThreads);
        out.writeInt(splitConcurrency);
        out.writeInt(barrierConcurrency);
        out.writeInt(callbackConcurrency);
        out.writeInt(lifecycleConcurrency);
        out.writeDouble(pendingRatio);
        out.writeDouble(byteRatio);
    }

    public static IpcSettings read(DataInput in) throws IOException {
        return builder()
                .maxMessageBytes(in.readInt())
                .segmentBytes(in.readInt())
                .ordinaryBytes(in.readInt())
                .checkpointBytes(in.readInt())
                .controlBytes(in.readInt())
                .maxPending(in.readInt())
                .reservedControl(in.readInt())
                .reservedCheckpoint(in.readInt())
                .requestTimeoutMs(in.readInt())
                .checkpointWaitMs(in.readInt())
                .handlerThreads(in.readInt())
                .checkpointHandlerThreads(in.readInt())
                .splitConcurrency(in.readInt())
                .barrierConcurrency(in.readInt())
                .callbackConcurrency(in.readInt())
                .lifecycleConcurrency(in.readInt())
                .pendingRatio(in.readDouble())
                .byteRatio(in.readDouble())
                .build()
                .validated();
    }
}
