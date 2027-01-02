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

package org.apache.seatunnel.engine.server.telemetry.metrics.entity;

import lombok.AllArgsConstructor;
import lombok.Data;

@Data
@AllArgsConstructor
public class JobCounter {
    private long createdJobCount;
    private long pendingJobCount;
    private long scheduledJobCount;
    private long runningJobCount;
    private long failingJobCount;
    private long failedJobCount;
    private long cancellingJobCount;
    private long canceledJobCount;
    private long finishedJobCount;
    private long doingSavepointJobCount;
    private long savepointDoneJobCount;

    public JobCounter(
            long createdJobCount,
            long pendingJobCount,
            long scheduledJobCount,
            long runningJobCount,
            long failingJobCount,
            long failedJobCount,
            long cancellingJobCount,
            long canceledJobCount,
            long finishedJobCount) {
        this(
                createdJobCount,
                pendingJobCount,
                scheduledJobCount,
                runningJobCount,
                failingJobCount,
                failedJobCount,
                cancellingJobCount,
                canceledJobCount,
                finishedJobCount,
                0L,
                0L);
    }
}
