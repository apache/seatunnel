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

import java.util.concurrent.ArrayBlockingQueue;
import java.util.concurrent.SynchronousQueue;
import java.util.concurrent.ThreadPoolExecutor;
import java.util.concurrent.TimeUnit;

import static org.apache.seatunnel.engine.server.process.ipc.JobProcessChannel.MAX_PENDING;
import static org.apache.seatunnel.engine.server.process.ipc.JobProcessChannel.daemon;
import static org.apache.seatunnel.engine.server.process.ipc.JobProcessChannel.isCheckpoint;
import static org.apache.seatunnel.engine.server.process.ipc.JobProcessChannel.isControl;
import static org.apache.seatunnel.engine.server.process.ipc.JobProcessChannel.isLease;

/**
 * An RPC handler can synchronously call back into the other JVM. Neither reading a frame nor
 * delivering the reply may require a free handler. A blocked response callback must not delay the
 * lease or cancellation of another execution.
 */
final class IpcDispatcher {
    // Reject excess ordinary calls instead of queueing nested calls behind their own callers.
    private final ThreadPoolExecutor ordinary =
            new ThreadPoolExecutor(
                    0,
                    32,
                    30,
                    TimeUnit.SECONDS,
                    new SynchronousQueue<>(),
                    action -> daemon(action, "job-ipc-handler"));
    private final ThreadPoolExecutor checkpoints = pool("checkpoint", 16, MAX_PENDING);
    // A new terminal can arrive as the preceding handler returns from enqueueing its receipt.
    // Keep that one queue position exclusive to the single terminal sender.
    private final ThreadPoolExecutor terminals = pool("terminal", 1, 1);
    private final ThreadPoolExecutor control = pool("control", 1, MAX_PENDING);
    private final ThreadPoolExecutor lease = pool("lease", 1, 4);

    // Each admitted call can schedule its deadline, a response and a disconnect concurrently.
    private final ThreadPoolExecutor replies = pool("reply", 4, 3 * MAX_PENDING);
    private final ThreadPoolExecutor checkpointReplies =
            pool("checkpoint-reply", 2, 3 * MAX_PENDING);
    private final ThreadPoolExecutor controlReplies = pool("control-reply", 1, 3 * MAX_PENDING);
    // Only one terminal can be decoding, completing or racing disconnection in this direction.
    private final ThreadPoolExecutor terminalReplies = pool("terminal-reply", 1, 3);
    private final ThreadPoolExecutor leaseReplies = pool("lease-reply", 1, 3 * MAX_PENDING);

    private static ThreadPoolExecutor pool(String name, int workers, int capacity) {
        ThreadPoolExecutor pool =
                new ThreadPoolExecutor(
                        workers,
                        workers,
                        30,
                        TimeUnit.SECONDS,
                        new ArrayBlockingQueue<>(capacity),
                        action -> daemon(action, "job-ipc-" + name));
        pool.allowCoreThreadTimeOut(true);
        return pool;
    }

    /** A queued handler may be discarded without ever entering its normal finally block. */
    private static final class Inbound implements Runnable {
        private final Runnable action;
        private final Runnable discard;

        Inbound(Runnable action, Runnable discard) {
            this.action = action;
            this.discard = discard;
        }

        @Override
        public void run() {
            action.run();
        }
    }

    void dispatch(String command, Runnable action, Runnable discard) {
        requests(command).execute(new Inbound(action, discard));
    }

    private static void stopHandlers(ThreadPoolExecutor handlers) {
        for (Runnable queued : handlers.shutdownNow()) {
            ((Inbound) queued).discard.run();
        }
    }

    private ThreadPoolExecutor requests(String command) {
        if (isTerminal(command)) {
            return terminals;
        }
        if (isCheckpoint(command)) {
            return checkpoints;
        }
        return isLease(command) ? lease : (isControl(command) ? control : ordinary);
    }

    static boolean isTerminal(String command) {
        return JobProcessChannel.TERMINAL.equals(command);
    }

    ThreadPoolExecutor replies(String command) {
        if (isTerminal(command)) {
            return terminalReplies;
        }
        if (isCheckpoint(command)) {
            return checkpointReplies;
        }
        return isLease(command) ? leaseReplies : (isControl(command) ? controlReplies : replies);
    }

    /** Never deliver failed futures on the reader. Preserve independent control progress. */
    void disconnect(java.util.List<PendingRequests.Request> outstanding, Throwable failure) {
        for (PendingRequests.Request request : outstanding) {
            replies(request.command).execute(() -> request.result.completeExceptionally(failure));
        }
        stopHandlers(ordinary);
        stopHandlers(checkpoints);
        stopHandlers(terminals);
        stopHandlers(control);
        stopHandlers(lease);
        replies.shutdown();
        checkpointReplies.shutdown();
        controlReplies.shutdown();
        terminalReplies.shutdown();
        leaseReplies.shutdown();
    }
}
