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

package org.apache.seatunnel.engine.server.protocol.task;

import com.hazelcast.internal.serialization.Data;

/**
 * Interprets the fields of an authenticated 3.1 client request. A message task decodes its
 * parameters once and invokes the same method whether the coordinator accepts a Hazelcast operation
 * or an engine protocol frame. The member that receives the client connection encodes the result
 * using the original client codec.
 *
 * @param <R> a Hazelcast operation awaiting invocation, or the future of a forwarded response
 */
interface LegacyClientRequests<R> {
    /** Cancels a job, or force-stops it when the released client sets {@code force}. */
    R cancelJob(long jobId, boolean force);

    /**
     * Reads up to {@code limit} retained entries. A null pipeline includes all pipelines. A
     * negative status ordinal includes all checkpoint states.
     */
    R getCheckpointHistory(long jobId, Integer pipelineId, int limit, int statusOrdinal);

    /** Reads the latest monitoring summary for the job, if one is available. */
    R getCheckpointOverview(long jobId);

    /** Reads the coordinator's rendered health metrics. */
    R getClusterHealthMetrics();

    /** Reads the latest pipeline checkpoints matching the restore mode encoded by the client. */
    R getJobCheckpoint(long jobId, int restoreModeCode);

    /** Reads the coordinator's diagnostic detail for the job. */
    R getJobDetailStatus(long jobId);

    /** Reads the retained or running execution graph in the representation expected by the SDK. */
    R getJobInfo(long jobId);

    /** Reads the metrics snapshot rendered for a single job. */
    R getJobMetrics(long jobId);

    /** Returns the status ordinal consumed by the released job-status codec. */
    R getJobStatus(long jobId);

    /** Reads the metrics for all running jobs from the coordinator. */
    R getRunningJobMetrics();

    /** Lists running and historical jobs visible to the coordinator. */
    R listJobStatus();

    /** Sends the SDK's diagnostic message to the member and obtains its reply. */
    R printMessage(String message);

    /** Requests a savepoint and completes the client response when the coordinator finishes it. */
    R savePointJob(long jobId);

    /**
     * Submits a deployment encoded by the 3.1 client. The supplied ID is used for the graph and its
     * restore request. The serialized graph may contain connector-specific payloads.
     */
    R submitJob(long jobId, Data job, boolean startWithSavepoint);

    /** Stores the serialized connector archive for this job and returns its registration ID. */
    R uploadConnectorJar(long jobId, Data connectorJar);

    /** Keeps the SDK request open until the coordinator can return the job result. */
    R waitForJobComplete(long jobId);
}
