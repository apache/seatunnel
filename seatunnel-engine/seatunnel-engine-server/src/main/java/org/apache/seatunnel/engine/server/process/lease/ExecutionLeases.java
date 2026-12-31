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

package org.apache.seatunnel.engine.server.process.lease;

import org.apache.seatunnel.engine.server.execution.TaskExecutionLease;
import org.apache.seatunnel.engine.server.execution.TaskGroupLocation;
import org.apache.seatunnel.engine.server.process.ipc.JobProcessChannel;
import org.apache.seatunnel.engine.server.task.operation.CheckTaskGroupOwnershipOperation;

import java.util.ArrayList;
import java.util.Map;
import java.util.concurrent.CancellationException;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.TimeUnit;

/**
 * Permissions are attached to executions, never to the process or a thread. The watchdog is the
 * only sender. It snapshots each phase before the RPC and applies replies to that exact snapshot.
 */
public final class ExecutionLeases {
    // A four-long claim fits comfortably inside the lease lane. Even a priority response fits
    // the small response window. Keep at most one such request outstanding per child.
    public static final int WIDTH = 4;
    public static final int PAGE = 384;
    private final Map<TaskGroupLocation, Permission> current = new ConcurrentHashMap<>();
    private final long duration;
    private final long hardLimit;

    ExecutionLeases(long duration, long hardLimit) {
        this.duration = duration;
        this.hardLimit = hardLimit;
    }

    public Permission begin(TaskGroupLocation group, long id) {
        return current.compute(
                group,
                (key, previous) -> {
                    if (previous != null) {
                        if (previous.id == id) {
                            return previous;
                        }
                        previous.close();
                    }
                    return new Permission(group, id);
                });
    }

    public void finish(TaskGroupLocation group, long id, boolean retain) {
        current.computeIfPresent(
                group,
                (key, permission) -> {
                    if (permission.id != id) {
                        return permission;
                    }
                    if (retain) {
                        permission.retain();
                        return permission;
                    }
                    permission.close();
                    return null;
                });
    }

    /** The parent validates every execution, including retained siblings on the same carrier. */
    boolean poll(JobProcessChannel channel) {
        var owners = new ArrayList<>(current.values());
        for (int offset = 0; offset < owners.size() || offset == 0; offset += PAGE) {
            int count = Math.min(PAGE, owners.size() - offset);
            long[] claims = new long[count * WIDTH];
            for (int i = 0; i < count; i++) {
                Permission entry = owners.get(offset + i);
                int base = i * WIDTH;
                claims[base] = entry.group.getPipelineId();
                claims[base + 1] = entry.group.getTaskGroupId();
                claims[base + 2] = entry.id;
                claims[base + 3] = entry.retained ? 1 : 0;
            }
            long sent = System.nanoTime();
            byte[] decisions = channel.<byte[]>request("lease", claims).join();
            long now = System.nanoTime();
            if (decisions.length != count + 1
                    || decisions[0] != CheckTaskGroupOwnershipOperation.OWNED) {
                return false;
            }
            for (int i = 0; i < count; i++) {
                owners.get(offset + i)
                        .apply(claims[i * WIDTH + 3] != 0, decisions[i + 1], sent, now);
            }
        }
        return true;
    }

    public final class Permission implements TaskExecutionLease {
        private final TaskGroupLocation group;
        private final long id;
        private volatile boolean retained;
        private volatile boolean closed;
        private volatile boolean granted;
        private volatile long since = System.nanoTime();

        Permission(TaskGroupLocation group, long id) {
            this.group = group;
            this.id = id;
        }

        synchronized void retain() {
            if (!retained && !closed) {
                granted = false;
                retained = true;
                since = System.nanoTime();
                notifyAll();
            }
        }

        synchronized void close() {
            closed = true;
            notifyAll();
        }

        synchronized void apply(boolean forCallback, byte status, long sent, long now) {
            if (closed || forCallback != retained) {
                return;
            }
            // Until FINISHED is acknowledged there is no callback grant to expire.
            // A confirmed revocation is final even before the first grant.
            if (status == CheckTaskGroupOwnershipOperation.REVOKED
                    || ((!retained || granted) && now - since >= hardLimit)) {
                close();
                return;
            }
            if (status == CheckTaskGroupOwnershipOperation.OWNED
                    && now - sent < duration
                    && (!granted || now - since < duration || sent - since >= duration)) {
                since = sent;
                granted = true;
                notifyAll();
            }
        }

        @Override
        public void awaitPermission() {
            check(false);
        }

        @Override
        public TaskExecutionLease checkpoint(long checkpointId, boolean completed) {
            boolean callback = retained;
            return () -> check(callback);
        }

        private void check(boolean callback) {
            if (granted
                    && System.nanoTime() - since < duration
                    && callback == retained
                    && !closed) {
                return;
            }
            synchronized (this) {
                long waitingSince = System.nanoTime();
                while (!closed && callback == retained) {
                    boolean pending = retained && !granted;
                    long elapsed = System.nanoTime() - (pending ? waitingSince : since);
                    if (granted && elapsed < duration) {
                        return;
                    }
                    if (elapsed >= hardLimit) {
                        // Fail this notification without revoking a grant that never existed.
                        if (!pending) {
                            close();
                        }
                        break;
                    }
                    try {
                        TimeUnit.NANOSECONDS.timedWait(this, hardLimit - elapsed);
                    } catch (InterruptedException interrupted) {
                        Thread.currentThread().interrupt();
                        throw new CancellationException("Interrupted waiting for execution " + id);
                    }
                }
            }
            throw new CancellationException("No permission for " + group + " execution " + id);
        }
    }
}
