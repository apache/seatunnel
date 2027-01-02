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

package org.apache.seatunnel.core.starter.seatunnel.command;

import org.apache.seatunnel.core.starter.SeaTunnel;
import org.apache.seatunnel.core.starter.enums.DryRun;
import org.apache.seatunnel.core.starter.enums.MasterType;
import org.apache.seatunnel.core.starter.seatunnel.args.ClientCommandArgs;
import org.apache.seatunnel.core.starter.seatunnel.multitable.MultiTableSinkTest;
import org.apache.seatunnel.engine.common.job.JobStatus;

import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

import java.time.Duration;
import java.util.ArrayList;

/**
 * {@code --sample-timeout} against a real local Zeta node: an under-limit streaming source never
 * completes on its own, so the sample is cancelled at the deadline instead of waiting forever.
 */
class SampleDryRunTimeoutTest {

    @Test
    void idleStreamingSourceIsCancelledAtTheDeadline() throws Exception {
        ClientCommandArgs args = sampleArgs("/config/fake_streaming_idle_to_inmemory.json", 10, 5);

        long start = System.nanoTime();
        SampleDryRunTimeoutException timeout =
                Assertions.assertThrows(
                        SampleDryRunTimeoutException.class,
                        () -> SeaTunnel.run(args.buildCommand()));
        Duration elapsed = Duration.ofNanos(System.nanoTime() - start);

        Assertions.assertEquals(Duration.ofSeconds(5), timeout.getTimeout());
        Assertions.assertEquals(JobStatus.CANCELED, timeout.getFinalStatus());
        // Node start-up and shutdown are inside the measurement; the bound only shows that the
        // client did not sit out the full cancel grace on top of the deadline.
        Assertions.assertTrue(elapsed.compareTo(Duration.ofSeconds(60)) < 0, "elapsed " + elapsed);
    }

    @Test
    void boundedSourceStillFinishesNormallyUnderTheTimeout() throws Exception {
        ClientCommandArgs args = sampleArgs("/config/fake_to_inmemory.json", 10, 120);

        Assertions.assertDoesNotThrow(() -> SeaTunnel.run(args.buildCommand()));
    }

    private static ClientCommandArgs sampleArgs(String resource, int limit, int timeoutSeconds)
            throws Exception {
        ClientCommandArgs args = new ClientCommandArgs();
        args.setVariables(new ArrayList<>());
        args.setConfigFile(MultiTableSinkTest.getTestConfigFile(resource));
        args.setMasterType(MasterType.LOCAL);
        args.setDryRun(DryRun.SAMPLE);
        args.setSampleLimit(limit);
        args.setSampleTimeoutSeconds(timeoutSeconds);
        return args;
    }
}
