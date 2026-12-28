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

package org.apache.seatunnel.engine.rpc;

import org.apache.seatunnel.api.annotation.Experimental;

import java.util.concurrent.atomic.AtomicLong;

/**
 * Monotonic generation guard for received requests.
 *
 * <p>A worker tracks the highest coordinator generation it has accepted. Once a newer generation is
 * observed, requests from an older one are rejected, so a coordinator that lost leadership cannot
 * keep instructing workers even if its messages are still in flight. The same rule applies to
 * worker epochs on the receiving side of worker reports.
 */
@Experimental
public final class GenerationFence {

    private final AtomicLong highest;

    /**
     * Creates a fence.
     *
     * @param initialGeneration generation already known to be current
     */
    public GenerationFence(long initialGeneration) {
        this.highest = new AtomicLong(initialGeneration);
    }

    /**
     * Records a generation and checks whether a request carrying it may be served.
     *
     * @param generation generation of the incoming request
     * @return true when the generation is at least the highest observed; a rejected generation does
     *     not lower the fence
     */
    public boolean accept(long generation) {
        while (true) {
            long current = highest.get();
            if (generation < current) {
                return false;
            }
            if (highest.compareAndSet(current, generation)) {
                return true;
            }
        }
    }

    /** @return highest generation observed so far */
    public long highest() {
        return highest.get();
    }
}
