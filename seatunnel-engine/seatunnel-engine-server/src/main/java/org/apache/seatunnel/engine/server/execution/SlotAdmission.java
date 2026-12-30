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

import org.apache.seatunnel.engine.core.job.JobRunIdentity;
import org.apache.seatunnel.engine.server.resourcemanager.resource.SystemLoadInfo;
import org.apache.seatunnel.engine.server.resourcemanager.worker.WorkerProfile;

import java.util.function.Supplier;

/** Local admission is independent of cluster placement and does not start a task. */
public interface SlotAdmission {
    default boolean reserve(long jobId, String sequence) {
        return reserve(jobId, null, sequence);
    }

    default boolean reserve(long jobId, JobRunIdentity run, String sequence) {
        return reserve(jobId, run, sequence, null);
    }

    /** The heap request applies once per job run on this Worker. Null selects its local default. */
    boolean reserve(long jobId, JobRunIdentity run, String sequence, Integer requestedHeapMb);

    /** Maximum lifetime of a permission issued under this reservation, measured in milliseconds. */
    long leaseHardLimitMillis();

    boolean owns(long jobId, JobRunIdentity run, String sequence);

    void releaseSlot(long jobId, JobRunIdentity run, String sequence);

    /** Sample off the heartbeat thread. */
    void sampleLoad();

    /** A missing admission sample must not be replaced by unrelated JVM measurements. */
    SystemLoadInfo heartbeatLoad(Supplier<SystemLoadInfo> localLoad);

    void describe(WorkerProfile profile);
}
