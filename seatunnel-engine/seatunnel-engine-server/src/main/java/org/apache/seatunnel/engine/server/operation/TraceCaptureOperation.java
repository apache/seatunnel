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

package org.apache.seatunnel.engine.server.operation;

import org.apache.seatunnel.engine.server.SeaTunnelServer;
import org.apache.seatunnel.engine.server.TaskExecutionService;
import org.apache.seatunnel.engine.server.serializable.ClientToServerOperationDataSerializerHook;

import com.hazelcast.core.HazelcastInstance;
import com.hazelcast.nio.ObjectDataInput;
import com.hazelcast.nio.ObjectDataOutput;
import com.hazelcast.nio.serialization.IdentifiedDataSerializable;
import com.hazelcast.spi.impl.operationservice.Operation;

import java.io.IOException;

/** Controls only the receiving worker's live tasks. Never transfers row objects. */
public class TraceCaptureOperation extends Operation implements IdentifiedDataSerializable {
    public enum Command {
        START,
        STOP,
        READ
    }

    private long jobId;
    private Command command;
    // Cluster time measures request age. Only the shared version orders commands across members.
    private long start;
    private long version;
    private String response;

    public TraceCaptureOperation() {}

    public TraceCaptureOperation(long jobId, Command command, long start, long version) {
        this.jobId = jobId;
        this.command = command;
        this.start = start;
        this.version = version;
    }

    /**
     * Allocate one sequence number before fan-out, regardless of which Jetty member received the
     * request. A single Hazelcast key serializes updates without retaining a counter per job.
     */
    public static long nextControlVersion(HazelcastInstance instance) {
        return instance.<String, Long>getMap("stainTraceControl")
                .compute("version", (key, previous) -> previous == null ? 1L : previous + 1L);
    }

    @Override
    public void run() {
        SeaTunnelServer server = getService();
        TaskExecutionService tasks = server.getTaskExecutionService();
        response = tasks == null ? null : tasks.traceCapture(jobId, command, start, version);
    }

    @Override
    public Object getResponse() {
        return response;
    }

    @Override
    public int getFactoryId() {
        return ClientToServerOperationDataSerializerHook.FACTORY_ID;
    }

    @Override
    public int getClassId() {
        return ClientToServerOperationDataSerializerHook.TRACE_CAPTURE_OPERATION;
    }

    @Override
    protected void writeInternal(ObjectDataOutput out) throws IOException {
        super.writeInternal(out);
        out.writeLong(jobId);
        out.writeString(command.name());
        out.writeLong(start);
        out.writeLong(version);
    }

    @Override
    protected void readInternal(ObjectDataInput in) throws IOException {
        super.readInternal(in);
        jobId = in.readLong();
        command = Command.valueOf(in.readString());
        start = in.readLong();
        version = in.readLong();
    }
}
