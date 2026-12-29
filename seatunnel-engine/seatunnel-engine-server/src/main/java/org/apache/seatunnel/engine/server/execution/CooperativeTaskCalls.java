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

package org.apache.seatunnel.engine.server.execution;

import java.util.HashSet;
import java.util.Set;

/**
 * Active cooperative calls of one task group deployment. A pool thread may run unrelated tasks
 * after a call returns. Registration, interruption and removal share one monitor so cancellation
 * cannot follow the thread into its next task.
 */
public final class CooperativeTaskCalls {
    private final Set<Thread> callers = new HashSet<>();
    private boolean cancelled;

    /**
     * Runs connector code outside the monitor. A cancelled deployment cannot start another call.
     */
    public boolean invoke(Task task) throws Exception {
        Thread caller = Thread.currentThread();
        synchronized (this) {
            if (cancelled) {
                return false;
            }
            callers.add(caller);
        }
        try {
            return task.call().isDone();
        } finally {
            synchronized (this) {
                callers.remove(caller);
                if (cancelled) {
                    // Do not carry this deployment's cancellation into cleanup or the next task.
                    Thread.interrupted();
                }
            }
        }
    }

    /** Interrupts only calls that still belong to this deployment, once. */
    public synchronized void cancel() {
        if (!cancelled) {
            cancelled = true;
            callers.forEach(Thread::interrupt);
        }
    }
}
