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

package org.apache.seatunnel.engine.server.protocol;

import org.apache.seatunnel.engine.hazelcast.compat.LegacyJobOperations;
import org.apache.seatunnel.engine.server.operation.CancelJobOperation;
import org.apache.seatunnel.engine.server.operation.GetCheckpointHistoryOperation;
import org.apache.seatunnel.engine.server.operation.GetCheckpointOverviewOperation;
import org.apache.seatunnel.engine.server.operation.GetClusterHealthMetricsOperation;
import org.apache.seatunnel.engine.server.operation.GetJobCheckpointOperation;
import org.apache.seatunnel.engine.server.operation.GetJobDetailStatusOperation;
import org.apache.seatunnel.engine.server.operation.GetJobInfoOperation;
import org.apache.seatunnel.engine.server.operation.GetJobMetricsOperation;
import org.apache.seatunnel.engine.server.operation.GetJobStatusOperation;
import org.apache.seatunnel.engine.server.operation.GetRunningJobMetricsOperation;
import org.apache.seatunnel.engine.server.operation.ListJobStatusOperation;
import org.apache.seatunnel.engine.server.operation.PrintMessageOperation;
import org.apache.seatunnel.engine.server.operation.SavePointJobOperation;
import org.apache.seatunnel.engine.server.operation.SubmitJobOperation;
import org.apache.seatunnel.engine.server.operation.UploadConnectorJarOperation;
import org.apache.seatunnel.engine.server.operation.WaitForJobCompleteOperation;

import com.hazelcast.internal.serialization.Data;
import com.hazelcast.spi.impl.operationservice.Operation;

/** Creates existing serializable engine operations for the Hazelcast 3.1 client adapter. */
public final class EngineLegacyJobOperations implements LegacyJobOperations {

    @Override
    public Operation cancelJob(long jobId, boolean force) {
        return new CancelJobOperation(jobId, force);
    }

    @Override
    public Operation getCheckpointHistory(
            long jobId, Integer pipelineId, int limit, int statusOrdinal) {
        return new GetCheckpointHistoryOperation(jobId, pipelineId, limit, statusOrdinal);
    }

    @Override
    public Operation getCheckpointOverview(long jobId) {
        return new GetCheckpointOverviewOperation(jobId);
    }

    @Override
    public Operation getClusterHealthMetrics() {
        return new GetClusterHealthMetricsOperation();
    }

    @Override
    public Operation getJobCheckpoint(long jobId, int restoreModeCode) {
        return new GetJobCheckpointOperation(jobId, restoreModeCode);
    }

    @Override
    public Operation getJobDetailStatus(long jobId) {
        return new GetJobDetailStatusOperation(jobId);
    }

    @Override
    public Operation getJobInfo(long jobId) {
        return new GetJobInfoOperation(jobId);
    }

    @Override
    public Operation getJobMetrics(long jobId) {
        return new GetJobMetricsOperation(jobId);
    }

    @Override
    public Operation getJobStatus(long jobId) {
        return new GetJobStatusOperation(jobId);
    }

    @Override
    public Operation getRunningJobMetrics() {
        return new GetRunningJobMetricsOperation();
    }

    @Override
    public Operation listJobStatus() {
        return new ListJobStatusOperation();
    }

    @Override
    public Operation printMessage(String message) {
        return new PrintMessageOperation(message);
    }

    @Override
    public Operation savePointJob(long jobId) {
        return new SavePointJobOperation(jobId);
    }

    @Override
    public Operation submitJob(long jobId, Data job, boolean startWithSavepoint) {
        return new SubmitJobOperation(jobId, job, startWithSavepoint);
    }

    @Override
    public Operation uploadConnectorJar(long jobId, Data connectorJar) {
        return new UploadConnectorJarOperation(jobId, connectorJar);
    }

    @Override
    public Operation waitForJobComplete(long jobId) {
        return new WaitForJobCompleteOperation(jobId);
    }
}
