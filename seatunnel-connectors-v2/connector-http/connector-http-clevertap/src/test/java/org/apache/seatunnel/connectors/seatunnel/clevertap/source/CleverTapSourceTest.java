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

package org.apache.seatunnel.connectors.seatunnel.clevertap.source;

import org.apache.seatunnel.api.common.JobContext;
import org.apache.seatunnel.api.configuration.ReadonlyConfig;
import org.apache.seatunnel.api.source.Boundedness;
import org.apache.seatunnel.common.constants.JobMode;

import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

import java.util.Collections;
import java.util.HashMap;
import java.util.Map;

public class CleverTapSourceTest {

    private static CleverTapSource source(boolean withToDate, JobMode mode) {
        Map<String, Object> options = new HashMap<>();
        options.put("account_id", "ACCOUNT");
        options.put("passcode", "SECRET");
        options.put("event_name", "App Launched");
        options.put("from_date", 20240101);
        if (withToDate) {
            options.put("to_date", 20240131);
        }
        options.put(
                "schema",
                Collections.singletonMap("fields", Collections.singletonMap("ts", "bigint")));
        CleverTapSource source = new CleverTapSource(ReadonlyConfig.fromMap(options));
        JobContext jobContext = new JobContext();
        jobContext.setJobMode(mode);
        source.setJobContext(jobContext);
        return source;
    }

    @Test
    public void testBoundednessFollowsJobMode() {
        Assertions.assertEquals(Boundedness.BOUNDED, source(true, JobMode.BATCH).getBoundedness());
        Assertions.assertEquals(
                Boundedness.UNBOUNDED, source(false, JobMode.STREAMING).getBoundedness());
    }

    @Test
    public void testBatchModeNeedsToDate() {
        Assertions.assertThrows(
                IllegalArgumentException.class,
                () -> source(false, JobMode.BATCH).getBoundedness());
    }
}
