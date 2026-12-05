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

import org.apache.seatunnel.api.common.metrics.Meter;
import org.apache.seatunnel.api.common.metrics.Unit;
import org.apache.seatunnel.engine.server.metrics.SeaTunnelMetricsContext;

import java.io.ObjectInputStream;
import java.io.ObjectOutputStream;
import java.nio.file.Files;
import java.nio.file.Path;

/** Writes and checks a persisted worker metrics context using the published 3.1.0 types. */
public final class LegacyTaskMetricsProbe {
    public static void main(String[] args) throws Exception {
        Path file = Path.of(args[1]);
        if ("write".equals(args[0])) {
            SeaTunnelMetricsContext metrics = new SeaTunnelMetricsContext();
            metrics.counter("records").set(325);
            metrics.meter("rate").markEvent(13);
            write(file, metrics);
        } else if ("read".equals(args[0])) {
            check(read(file));
        } else {
            throw new IllegalArgumentException("Unknown metrics operation " + args[0]);
        }
    }

    public static SeaTunnelMetricsContext read(Path file) throws Exception {
        try (ObjectInputStream input = new ObjectInputStream(Files.newInputStream(file))) {
            return (SeaTunnelMetricsContext) input.readObject();
        }
    }

    public static void write(Path file, SeaTunnelMetricsContext metrics) throws Exception {
        try (ObjectOutputStream output = new ObjectOutputStream(Files.newOutputStream(file))) {
            output.writeObject(metrics);
        }
    }

    public static void check(SeaTunnelMetricsContext metrics) {
        Meter meter = metrics.meter("rate");
        if (metrics.counter("records").getCount() != 325
                || metrics.counter("records").unit() != Unit.COUNT
                || meter.getCount() != 13
                || meter.unit() != Unit.COUNT
                || !(meter.getRate() > 0)) {
            throw new AssertionError("Unexpected restored worker metrics");
        }
    }
}
