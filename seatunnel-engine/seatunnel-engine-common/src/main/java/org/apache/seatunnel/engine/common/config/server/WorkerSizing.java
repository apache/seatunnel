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

package org.apache.seatunnel.engine.common.config.server;

/** Derives the number of dedicated workers from the slots a job needs. */
public final class WorkerSizing {
    private WorkerSizing() {}

    /**
     * Returns the smallest number of workers whose slots cover the required count.
     *
     * @param requiredSlots positive total slots needed by the job
     * @param slotsPerWorker positive slots exposed by one worker
     * @return ceiling of {@code requiredSlots / slotsPerWorker}
     * @throws IllegalArgumentException when either input is nonpositive or the result overflows
     */
    public static int workerCount(int requiredSlots, int slotsPerWorker) {
        if (requiredSlots <= 0) {
            throw new IllegalArgumentException("requiredSlots must be positive");
        }
        if (slotsPerWorker <= 0) {
            throw new IllegalArgumentException("slotsPerWorker must be positive");
        }
        int quotient = requiredSlots / slotsPerWorker;
        if (requiredSlots % slotsPerWorker != 0) {
            quotient++;
        }
        if (quotient <= 0) {
            throw new IllegalArgumentException(
                    "Derived worker count is not a positive int for "
                            + requiredSlots
                            + " slots and "
                            + slotsPerWorker
                            + " slots per worker");
        }
        return quotient;
    }
}
