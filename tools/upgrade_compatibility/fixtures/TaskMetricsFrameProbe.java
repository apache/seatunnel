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

import org.apache.seatunnel.engine.protocol.WorkerMetricsProtocol;
import org.apache.seatunnel.engine.server.metrics.SeaTunnelMetricsContext;

import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.DataInputStream;
import java.io.DataOutputStream;
import java.nio.file.Path;

/** Round-trips the released metric instruments through the current member protocol and storage. */
public final class TaskMetricsFrameProbe {
    public static void main(String[] args) throws Exception {
        SeaTunnelMetricsContext released = LegacyTaskMetricsProbe.read(Path.of(args[0]));
        LegacyTaskMetricsProbe.check(released);
        ByteArrayOutputStream wire = new ByteArrayOutputStream();
        WorkerMetricsProtocol.write(new DataOutputStream(wire), released);
        DataInputStream input = new DataInputStream(new ByteArrayInputStream(wire.toByteArray()));
        SeaTunnelMetricsContext restored = WorkerMetricsProtocol.read(input);
        if (input.available() != 0) {
            throw new AssertionError("Trailing worker metric data");
        }
        LegacyTaskMetricsProbe.check(restored);
        LegacyTaskMetricsProbe.write(Path.of(args[1]), restored);
    }
}
