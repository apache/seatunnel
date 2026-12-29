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

package org.apache.seatunnel.resource.process.admission;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;

/**
 * Measures CPU consumption between samples of the same cgroup. The worker itself may be unlimited
 * while one of its ancestors imposes a shared quota.
 */
final class CpuSample {
    private final long nanos;
    private final long micros;
    private final double cores;

    private CpuSample(long micros, double cores) {
        this.nanos = System.nanoTime();
        this.micros = micros;
        this.cores = cores;
    }

    static CpuSample read(Path path) throws IOException {
        Path max = path.resolve("cpu.max");
        if (Files.notExists(max)) {
            return null;
        }
        String[] fields = Files.readString(max).trim().split("\\s+");
        if ("max".equals(fields[0])) {
            return null;
        }
        if (fields.length != 2) {
            throw new IOException("Invalid CPU quota in " + max);
        }
        long quota = Long.parseLong(fields[0]);
        long period = Long.parseLong(fields[1]);
        if (quota <= 0 || period <= 0) {
            throw new IOException("Invalid CPU quota in " + max);
        }
        for (String line : Files.readAllLines(path.resolve("cpu.stat"))) {
            if (line.startsWith("usage_usec ")) {
                long usage = Long.parseLong(line.substring("usage_usec ".length()).trim());
                if (usage >= 0) {
                    return new CpuSample(usage, (double) quota / period);
                }
            }
        }
        throw new IOException("Missing CPU usage in " + path);
    }

    double loadSince(CpuSample previous) {
        if (previous == null
                || cores != previous.cores
                || micros < previous.micros
                || nanos <= previous.nanos) {
            return 0;
        }
        return Math.min(1, (micros - previous.micros) * 1000.0 / (nanos - previous.nanos) / cores);
    }
}
