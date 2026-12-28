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

import org.junit.jupiter.api.Test;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;

class WorkerSizingTest {

    @Test
    void dividesEvenlyWhenSlotsMatch() {
        assertEquals(1, WorkerSizing.workerCount(2, 2));
        assertEquals(6, WorkerSizing.workerCount(12, 2));
    }

    @Test
    void roundsUpWhenSlotsDoNotMatch() {
        assertEquals(1, WorkerSizing.workerCount(1, 2));
        assertEquals(7, WorkerSizing.workerCount(13, 2));
        assertEquals(4, WorkerSizing.workerCount(10, 3));
    }

    @Test
    void handlesLargeCountsWithoutOverflow() {
        assertEquals(Integer.MAX_VALUE, WorkerSizing.workerCount(Integer.MAX_VALUE, 1));
        assertEquals(1073741824, WorkerSizing.workerCount(Integer.MAX_VALUE, 2));
    }

    @Test
    void rejectsNonPositiveInputs() {
        assertThrows(IllegalArgumentException.class, () -> WorkerSizing.workerCount(0, 1));
        assertThrows(IllegalArgumentException.class, () -> WorkerSizing.workerCount(-1, 1));
        assertThrows(IllegalArgumentException.class, () -> WorkerSizing.workerCount(1, 0));
        assertThrows(IllegalArgumentException.class, () -> WorkerSizing.workerCount(1, -1));
    }
}
