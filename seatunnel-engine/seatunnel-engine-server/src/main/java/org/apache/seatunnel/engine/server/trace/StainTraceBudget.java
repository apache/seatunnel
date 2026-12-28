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

package org.apache.seatunnel.engine.server.trace;

/** Tracks a simple per-second budget so each worker can cap stain trace generation. */
public final class StainTraceBudget {
    private long second = Long.MIN_VALUE;
    private int count;

    /**
     * Rolls the window forward and reserves a slot under the same lock. A delayed source may still
     * carry a timestamp from a previous second, whose budget has already closed.
     */
    public synchronized boolean tryAcquire(int maxPerSecond, long nowMs) {
        if (maxPerSecond <= 0) {
            return false;
        }
        long nowSecond = nowMs / 1000L;
        if (nowSecond < second) {
            return false;
        }
        if (nowSecond > second) {
            second = nowSecond;
            count = 0;
        }
        if (count >= maxPerSecond) {
            return false;
        }
        count++;
        return true;
    }
}
