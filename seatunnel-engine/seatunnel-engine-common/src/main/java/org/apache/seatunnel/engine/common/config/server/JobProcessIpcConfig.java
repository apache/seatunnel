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

package org.apache.seatunnel.engine.common.config.server;

import org.apache.seatunnel.api.configuration.Option;
import org.apache.seatunnel.api.configuration.Options;

import lombok.Data;

/** Per-worker channel limits. The process provider resolves these ceilings against both heaps. */
@Data
public final class JobProcessIpcConfig {
    public static final Option<String> IPC =
            Options.key("job-process-ipc")
                    .stringType()
                    .noDefaultValue()
                    .withDescription("Per-process IPC limits.");
    public static final Option<String> FLOW_CONTROL =
            Options.key("job-process-flow-control")
                    .stringType()
                    .noDefaultValue()
                    .withDescription("Task operation concurrency limits.");
    public static final Option<Double> HEAP_RATIO =
            Options.key("heap-ratio")
                    .doubleType()
                    .defaultValue(0.5)
                    .withDescription("Fraction of the parent JVM heap shared by IPC channels.");
    public static final Option<Double> CHILD_HEAP_RATIO =
            Options.key("child-heap-ratio")
                    .doubleType()
                    .defaultValue(0.75)
                    .withDescription("Maximum share of each child heap available for IPC.");
    public static final Option<Integer> MAX_MESSAGE_SIZE_MB =
            Options.key("max-message-size-mb")
                    .intType()
                    .defaultValue(64)
                    .withDescription("Maximum encoded message size in MiB before heap limits.");
    public static final Option<Integer> SEGMENT_SIZE_KB =
            Options.key("segment-size-kb")
                    .intType()
                    .defaultValue(64)
                    .withDescription(
                            "Segment size in KiB between opportunities to deliver urgent replies.");
    public static final Option<Integer> MAX_PENDING_REQUESTS =
            Options.key("max-pending-requests")
                    .intType()
                    .defaultValue(256)
                    .withDescription("Total outstanding requests per channel and direction.");
    public static final Option<Integer> ORDINARY_INFLIGHT_MB =
            Options.key("ordinary-inflight-mb")
                    .intType()
                    .defaultValue(32)
                    .withDescription("Ordinary outbound byte window in MiB.");
    public static final Option<Integer> CHECKPOINT_INFLIGHT_MB =
            Options.key("checkpoint-inflight-mb")
                    .intType()
                    .defaultValue(64)
                    .withDescription("Checkpoint and large split outbound byte window in MiB.");
    public static final Option<Integer> CONTROL_INFLIGHT_MB =
            Options.key("control-inflight-mb")
                    .intType()
                    .defaultValue(64)
                    .withDescription("Control outbound byte window in MiB.");
    public static final Option<Integer> RESERVED_CONTROL_REQUESTS =
            Options.key("reserved-control-requests")
                    .intType()
                    .defaultValue(8)
                    .withDescription("Request slots reserved for control including renewal.");
    public static final Option<Integer> RESERVED_CHECKPOINT_REQUESTS =
            Options.key("reserved-checkpoint-requests")
                    .intType()
                    .defaultValue(64)
                    .withDescription("Request slots reserved for checkpoint traffic.");
    public static final Option<Integer> REQUEST_TIMEOUT_MS =
            Options.key("request-timeout-ms")
                    .intType()
                    .defaultValue(60000)
                    .withDescription("RPC deadline in milliseconds. A timeout closes the channel.");
    public static final Option<Integer> CHECKPOINT_BYTE_WAIT_TIMEOUT_MS =
            Options.key("checkpoint-byte-wait-timeout-ms")
                    .intType()
                    .defaultValue(5000)
                    .withDescription(
                            "Maximum wait for checkpoint encoding capacity in milliseconds.");
    public static final Option<Integer> HANDLER_THREADS =
            Options.key("handler-threads")
                    .intType()
                    .defaultValue(32)
                    .withDescription("Maximum ordinary handler threads per endpoint.");
    public static final Option<Integer> CHECKPOINT_HANDLER_THREADS =
            Options.key("checkpoint-handler-threads")
                    .intType()
                    .defaultValue(16)
                    .withDescription("Maximum checkpoint handler threads per endpoint.");
    public static final Option<Integer> MAX_CONCURRENT_SPLIT_REQUESTS =
            Options.key("max-concurrent-split-requests")
                    .intType()
                    .defaultValue(8)
                    .withDescription("Concurrent split requests per endpoint.");
    public static final Option<Integer> MAX_CONCURRENT_BARRIERS =
            Options.key("max-concurrent-barriers")
                    .intType()
                    .defaultValue(16)
                    .withDescription("Maximum barrier fan-out before heap and thread limits.");
    public static final Option<Integer> MAX_CONCURRENT_CHECKPOINT_CALLBACKS =
            Options.key("max-concurrent-checkpoint-callbacks")
                    .intType()
                    .defaultValue(64)
                    .withDescription("Concurrent checkpoint callbacks per endpoint.");
    public static final Option<Integer> MAX_CONCURRENT_LIFECYCLE_REQUESTS =
            Options.key("max-concurrent-lifecycle-requests")
                    .intType()
                    .defaultValue(4)
                    .withDescription("Concurrent lifecycle requests per endpoint.");
    public static final Option<Integer> RESERVED_NESTED_HANDLERS =
            Options.key("reserved-nested-handlers")
                    .intType()
                    .defaultValue(4)
                    .withDescription("Ordinary threads left for nested callbacks.");

    private double heapRatio = HEAP_RATIO.defaultValue();
    private double childHeapRatio = CHILD_HEAP_RATIO.defaultValue();
    private int maxMessageSizeMb = MAX_MESSAGE_SIZE_MB.defaultValue();
    private int segmentSizeKb = SEGMENT_SIZE_KB.defaultValue();
    private int maxPendingRequests = MAX_PENDING_REQUESTS.defaultValue();
    private int ordinaryInflightMb = ORDINARY_INFLIGHT_MB.defaultValue();
    private int checkpointInflightMb = CHECKPOINT_INFLIGHT_MB.defaultValue();
    private int controlInflightMb = CONTROL_INFLIGHT_MB.defaultValue();
    private int reservedControlRequests = RESERVED_CONTROL_REQUESTS.defaultValue();
    private int reservedCheckpointRequests = RESERVED_CHECKPOINT_REQUESTS.defaultValue();
    private int requestTimeoutMs = REQUEST_TIMEOUT_MS.defaultValue();
    private int checkpointByteWaitTimeoutMs = CHECKPOINT_BYTE_WAIT_TIMEOUT_MS.defaultValue();
    private int handlerThreads = HANDLER_THREADS.defaultValue();
    private int checkpointHandlerThreads = CHECKPOINT_HANDLER_THREADS.defaultValue();
    private int maxConcurrentSplitRequests = MAX_CONCURRENT_SPLIT_REQUESTS.defaultValue();
    private int maxConcurrentBarriers = MAX_CONCURRENT_BARRIERS.defaultValue();
    private int maxConcurrentCheckpointCallbacks =
            MAX_CONCURRENT_CHECKPOINT_CALLBACKS.defaultValue();
    private int maxConcurrentLifecycleRequests = MAX_CONCURRENT_LIFECYCLE_REQUESTS.defaultValue();
    private int reservedNestedHandlers = RESERVED_NESTED_HANDLERS.defaultValue();
}
