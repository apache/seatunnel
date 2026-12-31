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
import org.apache.seatunnel.resource.process.ipc.IpcSettings;

import org.junit.jupiter.api.Test;

import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.DataInputStream;
import java.io.EOFException;
import java.nio.file.Path;
import java.util.Arrays;
import java.util.List;
import java.util.Optional;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;

class ProcessConfigTest {
    @Test
    void bootstrapLeavesTheFirstIpcFrameUntouched() throws Exception {
        EngineConfig config = new EngineConfig();
        config.setTimerFlushPoolSize(11);
        config.setStainTraceSampleRate(26);
        ProcessSpecification spec =
                new ProcessSpecification(
                        91L, 256, 2, 2000, Optional.empty(), IpcSettings.defaults());
        for (Optional<Path> leaf :
                List.of(Optional.<Path>empty(), Optional.of(Path.of("job-91")))) {
            ByteArrayOutputStream bytes = new ByteArrayOutputStream();
            ProcessConfig.write(bytes, spec, leaf, config);
            bytes.write(17);
            byte[] payload = bytes.toByteArray();
            DataInputStream input = new DataInputStream(new ByteArrayInputStream(payload));
            ProcessConfig parsed = ProcessConfig.read(input);
            assertEquals(spec.getJobId(), parsed.getJobId());
            assertEquals(spec.getHaltMillis(), parsed.getHaltMillis());
            assertEquals(leaf, parsed.getLeaf());
            assertEquals(spec.getIpc(), parsed.getIpc());
            assertEquals(11, parsed.getSettings().getEngineConfig().getTimerFlushPoolSize());
            assertEquals(26, parsed.getSettings().getEngineConfig().getStainTraceSampleRate());
            assertEquals(17, input.readUnsignedByte());
            assertThrows(
                    EOFException.class,
                    () ->
                            ProcessConfig.read(
                                    new DataInputStream(
                                            new ByteArrayInputStream(
                                                    Arrays.copyOf(payload, payload.length - 2)))));
        }
    }
}
