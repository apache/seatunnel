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

package org.apache.seatunnel.benchmark;

import org.apache.seatunnel.benchmark.process.JobProcessIpcFixture;
import org.apache.seatunnel.benchmark.process.JobProcessIpcFixture.Payload;
import org.apache.seatunnel.resource.process.ProcessAdmissionFixture;

import org.junit.jupiter.api.Test;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

class JobProcessBenchmarkTest {
    @Test
    void admissionKeepsTheSameNumberOfJobsBetweenCalls() {
        ProcessAdmissionFixture fixture = new ProcessAdmissionFixture(3);
        for (int i = 0; i < 3; i++) {
            assertTrue(fixture.admitNewJob());
            assertTrue(fixture.reuseJob());
        }
    }

    @Test
    void roundTripsAndLeasesShareOnePeerAcrossRepeatedTransfers() throws Exception {
        try (JobProcessIpcFixture ipc = new JobProcessIpcFixture(32)) {
            Payload small = new Payload(1024, 1);
            assertEquals(ipc.roundTrip(small), ipc.nestedCall(small));
            assertThrows(IllegalArgumentException.class, () -> ipc.beginUpload(small));
            Payload large = new Payload(1024 * 1024 + 17, 2);
            ipc.checkpoint(large);
            for (int i = 0; i < 3; i++) {
                ipc.beginUpload(large);
                assertTrue(ipc.renewLease());
                ipc.finishUpload(large);
            }
            assertEquals(ipc.roundTrip(small), ipc.nestedCall(small));
        }
    }
}
