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

package org.apache.seatunnel.resource.process.config;

import org.apache.seatunnel.engine.common.config.EngineConfig;
import org.apache.seatunnel.engine.common.config.SeaTunnelConfig;
import org.apache.seatunnel.engine.common.config.server.ThreadShareMode;
import org.apache.seatunnel.resource.process.ipc.IpcSettings;

import lombok.AccessLevel;
import lombok.Getter;
import lombok.RequiredArgsConstructor;

import java.io.DataInputStream;
import java.io.DataOutputStream;
import java.io.IOException;
import java.io.OutputStream;
import java.nio.file.Path;
import java.util.Optional;

/** Unframed bootstrap exchanged exactly once before either side starts its IPC channel. */
@Getter
@RequiredArgsConstructor(access = AccessLevel.PRIVATE)
public final class ProcessConfig {
    private final long jobId;
    private final long haltMillis;
    private final Optional<Path> leaf;
    private final SeaTunnelConfig settings;
    private final IpcSettings ipc;

    /**
     * Send only the task runtime settings. The parent retains cluster membership and credentials.
     */
    public static void write(
            OutputStream stream,
            ProcessSpecification spec,
            Optional<Path> leaf,
            EngineConfig config)
            throws IOException {
        DataOutputStream out = new DataOutputStream(stream);
        out.writeLong(spec.getJobId());
        out.writeLong(spec.getHaltMillis());
        out.writeBoolean(leaf.isPresent());
        if (leaf.isPresent()) {
            out.writeUTF(leaf.get().toString());
        }
        out.writeUTF(config.getTaskExecutionThreadShareMode().name());
        out.writeInt(config.getTimerFlushPoolSize());
        out.writeInt(config.getJobMetricsBackupInterval());
        out.writeBoolean(config.isClassloaderCacheMode());
        out.writeBoolean(config.isStainTraceEnabled());
        out.writeInt(config.getStainTraceSampleRate());
        out.writeInt(config.getStainTraceMaxTracesPerSecondPerWorker());
        out.writeInt(config.getStainTraceMaxEntriesPerTrace());
        out.writeBoolean(config.isStainTracePropagateToAllSplits());
        spec.getIpc().write(out);
        out.flush();
    }

    /** Leave the first framed request on the same input stream for the channel reader. */
    public static ProcessConfig read(DataInputStream in) throws IOException {
        long jobId = in.readLong();
        long haltMillis = in.readLong();
        Optional<Path> leaf =
                in.readBoolean() ? Optional.of(Path.of(in.readUTF())) : Optional.empty();
        SeaTunnelConfig settings = new SeaTunnelConfig();
        EngineConfig config = settings.getEngineConfig();
        config.setTaskExecutionThreadShareMode(ThreadShareMode.valueOf(in.readUTF()));
        config.setTimerFlushPoolSize(in.readInt());
        config.setJobMetricsBackupInterval(in.readInt());
        config.setClassloaderCacheMode(in.readBoolean());
        config.setStainTraceEnabled(in.readBoolean());
        config.setStainTraceSampleRate(in.readInt());
        config.setStainTraceMaxTracesPerSecondPerWorker(in.readInt());
        config.setStainTraceMaxEntriesPerTrace(in.readInt());
        config.setStainTracePropagateToAllSplits(in.readBoolean());
        return new ProcessConfig(jobId, haltMillis, leaf, settings, IpcSettings.read(in));
    }
}
