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

import java.nio.file.Path;
import java.util.Map;

/** Immutable load and memory accounting from a single sampling round. */
final class LoadSample {
    final long timestamp;
    final String reason;
    final boolean unsafeToStart;
    final long available;
    final Map<Path, Long> usage;
    final double cpu;
    final double used;

    LoadSample(
            long timestamp,
            String reason,
            boolean unsafeToStart,
            long available,
            Map<Path, Long> usage,
            double cpu,
            double used) {
        this.timestamp = timestamp;
        this.reason = reason;
        this.unsafeToStart = unsafeToStart;
        this.available = available;
        this.usage = usage;
        this.cpu = cpu;
        this.used = used;
    }
}
