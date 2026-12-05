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

package org.apache.seatunnel.engine.hazelcast.compat;

import com.hazelcast.internal.serialization.Data;

/**
 * Converts an authenticated 3.1 client request into a local operation or a forwarded engine
 * command.
 */
public interface LegacyClientRequests<R> {
    /**
     * Handles the released {@code cancelJob} request.
     *
     * @param jobId legacy job identifier
     * @param force whether to force-stop the job
     * @return operation or result supplied by this implementation
     */
    R cancelJob(long jobId, boolean force);

    /**
     * Handles the released {@code getCheckpointHistory} request.
     *
     * @param jobId legacy job identifier
     * @param pipelineId optional pipeline filter
     * @param limit maximum number of entries requested
     * @param statusOrdinal legacy checkpoint status filter
     * @return operation or result supplied by this implementation
     */
    R getCheckpointHistory(long jobId, Integer pipelineId, int limit, int statusOrdinal);

    /**
     * Handles the released {@code getCheckpointOverview} request.
     *
     * @param jobId legacy job identifier
     * @return operation or result supplied by this implementation
     */
    R getCheckpointOverview(long jobId);

    /**
     * Handles the released {@code getClusterHealthMetrics} request.
     *
     * @return operation or result supplied by this implementation
     */
    R getClusterHealthMetrics();

    /**
     * Handles the released {@code getJobCheckpoint} request.
     *
     * @param jobId legacy job identifier
     * @param restoreModeCode wire restore mode code
     * @return operation or result supplied by this implementation
     */
    R getJobCheckpoint(long jobId, int restoreModeCode);

    /**
     * Handles the released {@code getJobDetailStatus} request.
     *
     * @param jobId legacy job identifier
     * @return operation or result supplied by this implementation
     */
    R getJobDetailStatus(long jobId);

    /**
     * Handles the released {@code getJobInfo} request.
     *
     * @param jobId legacy job identifier
     * @return operation or result supplied by this implementation
     */
    R getJobInfo(long jobId);

    /**
     * Handles the released {@code getJobMetrics} request.
     *
     * @param jobId legacy job identifier
     * @return operation or result supplied by this implementation
     */
    R getJobMetrics(long jobId);

    /**
     * Handles the released {@code getJobStatus} request.
     *
     * @param jobId legacy job identifier
     * @return operation or result supplied by this implementation
     */
    R getJobStatus(long jobId);

    /**
     * Handles the released {@code getRunningJobMetrics} request.
     *
     * @return operation or result supplied by this implementation
     */
    R getRunningJobMetrics();

    /**
     * Handles the released {@code listJobStatus} request.
     *
     * @return operation or result supplied by this implementation
     */
    R listJobStatus();

    /**
     * Handles the released {@code printMessage} request.
     *
     * @param message message payload
     * @return operation or result supplied by this implementation
     */
    R printMessage(String message);

    /**
     * Handles the released {@code savePointJob} request.
     *
     * @param jobId legacy job identifier
     * @return operation or result supplied by this implementation
     */
    R savePointJob(long jobId);

    /**
     * Handles the released {@code submitJob} request.
     *
     * @param jobId legacy job identifier
     * @param job serialized 3.1 job descriptor
     * @param startWithSavepoint whether to restore the job from its savepoint
     * @return operation or result supplied by this implementation
     */
    R submitJob(long jobId, Data job, boolean startWithSavepoint);

    /**
     * Handles the released {@code uploadConnectorJar} request.
     *
     * @param jobId legacy job identifier
     * @param connectorJar legacy serialized connector JAR
     * @return operation or result supplied by this implementation
     */
    R uploadConnectorJar(long jobId, Data connectorJar);

    /**
     * Handles the released {@code waitForJobComplete} request.
     *
     * @param jobId legacy job identifier
     * @return operation or result supplied by this implementation
     */
    R waitForJobComplete(long jobId);
}
