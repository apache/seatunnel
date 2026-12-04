/*
 * Licensed to the Apache Software Foundation (ASF) under one or more
 * contributor license agreements.  See the NOTICE file distributed with
 * this work for additional information regarding copyright ownership.
 * The ASF licenses this file to You under the Apache License, Version 2.0
 * (the "License"); you may not use this file except in compliance with
 * the License.  You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package org.apache.seatunnel.engine.server.diagnostic;

import org.apache.seatunnel.engine.common.job.JobStatus;
import org.apache.seatunnel.engine.server.execution.PendingSourceState;

import lombok.AllArgsConstructor;
import lombok.Data;
import lombok.NoArgsConstructor;

import java.io.Serializable;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;

@Data
@NoArgsConstructor
@AllArgsConstructor
public class PendingJobDiagnostic implements Serializable {
    // The value this class had before workerGroup was added, so that nodes built without the
    // field can still exchange diagnostics with nodes that have it.
    private static final long serialVersionUID = 8223400367052046469L;

    private long jobId;
    private String jobName;
    private PendingSourceState pendingSourceState;
    private JobStatus jobStatus;
    private long enqueueTimestamp;
    private long checkTime;
    private long waitDurationMs;
    private int checkCount;
    private int totalTaskGroups;
    private int allocatedTaskGroups;
    private int lackingTaskGroups;
    private String failureReason;
    private String failureMessage;
    private Map<String, String> tagFilter;
    private List<Long> blockingJobIds = new ArrayList<>();
    private List<PendingPipelineDiagnostic> pipelines = new ArrayList<>();
    private List<PendingTaskGroupDiagnostic> lackingTaskGroupDiagnostics = new ArrayList<>();

    /** Worker group named by the job; only set when worker groups are enabled. */
    private String workerGroup;
}
