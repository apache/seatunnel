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

package org.apache.seatunnel.resource.process.worker.executor;

import org.apache.seatunnel.resource.process.cgroup.JobProcessCgroup;
import org.apache.seatunnel.resource.process.config.ProcessConfig;
import org.apache.seatunnel.resource.process.ipc.JobProcessChannel;
import org.apache.seatunnel.resource.process.ipc.transport.JobProcessReplies;
import org.apache.seatunnel.resource.process.lease.JobProcessLease;

import com.hazelcast.internal.serialization.InternalSerializationService;
import com.hazelcast.internal.serialization.impl.DefaultSerializationServiceBuilder;

import java.io.DataInputStream;
import java.io.InputStream;
import java.io.OutputStream;
import java.nio.file.Path;
import java.util.Optional;

/** Starts a task executor using only its inherited worker IPC streams. */
public final class TaskExecutorMain {
    private TaskExecutorMain() {}

    /** Bind the inherited IPC streams before starting any connector code. */
    public static void main(String[] args) throws Exception {
        System.setOut(System.err);
        OutputStream replies = JobProcessReplies.child();
        DataInputStream requests = new DataInputStream(System.in);
        System.setIn(InputStream.nullInputStream());
        ProcessConfig bootstrap = ProcessConfig.read(requests);
        Runnable terminate = termination(bootstrap.getJobId(), bootstrap.getLeaf());
        InternalSerializationService serializer =
                (InternalSerializationService) new DefaultSerializationServiceBuilder().build();
        JobProcessChannel channel =
                new JobProcessChannel(
                        serializer,
                        requests,
                        replies,
                        failure -> terminate.run(),
                        bootstrap.getIpc());
        JobProcessLease lease = JobProcessLease.create(bootstrap.getHaltMillis(), terminate);
        TaskExecutor executor =
                new TaskExecutor(
                        bootstrap.getJobId(), bootstrap.getSettings(), serializer, channel, lease);
        executor.run();
    }

    /** On loss of the parent, reap only the child group assigned at bootstrap. */
    private static Runnable termination(long jobId, Optional<Path> leaf) {
        return () -> {
            try {
                leaf.ifPresent(path -> JobProcessCgroup.killOwnGroup(path, jobId));
            } finally {
                Runtime.getRuntime().halt(1);
            }
        };
    }
}
