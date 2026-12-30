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

/**
 * One endpoint charges both directions before a JVM starts. For frame limit F each direction
 * reserves F/2 for ordinary requests, F for checkpoints, F for responses and 1 MiB for control.
 * Allow another full frame per direction for decoding and queued objects. These are wire budgets,
 * not an estimate of the live set of arbitrary connector objects.
 */
public final class IpcBudget {
    private static final int MIB = 1024 * 1024;
    private static final int MIN_FRAME = 4 * MIB;
    static final IpcBudget FULL = new IpcBudget(JobProcessChannel.MAX_FRAME);

    public final int frame;
    final int ordinary;
    final int inbound;
    public final int charge;

    private IpcBudget(int frame) {
        this.frame = frame;
        ordinary = frame / 2;
        inbound = ordinary + 2 * frame + MIB;
        charge = 2 * (inbound + frame);
    }

    /** Leave at least a quarter of the child heap to the runtime and tasks. */
    public static IpcBudget child(long heap) {
        return affordable(heap - heap / 4);
    }

    /** Split half the Worker heap across the configured processes, subject to a usable minimum. */
    public static IpcBudget worker(long pool, int processes, long maxChildHeap) {
        long share = Math.max(new IpcBudget(MIN_FRAME).charge, pool / Math.max(1, processes));
        return affordable(Math.min(pool, share)).narrow(child(maxChildHeap).frame);
    }

    private static IpcBudget affordable(long bytes) {
        long frame = Math.min((bytes - 2L * MIB) / 7, FULL.frame);
        if (frame < MIN_FRAME) {
            throw new IllegalArgumentException("Insufficient heap for job IPC: " + bytes);
        }
        return FULL.narrow((int) frame / MIB * MIB);
    }

    public IpcBudget narrow(int offered) {
        if (offered < MIN_FRAME || offered > FULL.frame || offered % MIB != 0) {
            throw new IllegalArgumentException("Invalid job IPC frame offer: " + offered);
        }
        return offered < frame ? new IpcBudget(offered) : this;
    }
}
