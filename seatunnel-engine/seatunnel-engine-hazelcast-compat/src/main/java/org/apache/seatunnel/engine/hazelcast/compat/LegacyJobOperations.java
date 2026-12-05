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
import com.hazelcast.spi.impl.operationservice.Operation;

/**
 * Binds the stable 3.1.0 client frames to member-side operations. The engine installs this binding
 * on its Hazelcast node extension, keeping message decoding independent of engine-server.
 */
public interface LegacyJobOperations {

    /** Implemented by each SeaTunnel Hazelcast member that accepts legacy client traffic. */
    interface Provider {
        /** @return this member's immutable bindings to engine operation implementations */
        LegacyJobOperations legacyJobOperations();
    }

    /**
     * Creates the member operation for the legacy {@code cancelJob} request.
     *
     * @param jobId legacy job identifier
     * @param force whether to force-stop the job
     * @return engine operation for the member protocol
     */
    Operation cancelJob(long jobId, boolean force);

    /**
     * Creates the member operation for the legacy {@code getCheckpointHistory} request.
     *
     * @param jobId legacy job identifier
     * @param pipelineId optional pipeline filter
     * @param limit maximum number of entries requested
     * @param statusOrdinal legacy checkpoint status filter
     * @return engine operation for the member protocol
     */
    Operation getCheckpointHistory(long jobId, Integer pipelineId, int limit, int statusOrdinal);

    /**
     * Creates the member operation for the legacy {@code getCheckpointOverview} request.
     *
     * @param jobId legacy job identifier
     * @return engine operation for the member protocol
     */
    Operation getCheckpointOverview(long jobId);

    /**
     * Creates the member operation for the legacy {@code getClusterHealthMetrics} request.
     *
     * @return engine operation for the member protocol
     */
    Operation getClusterHealthMetrics();

    /**
     * Creates the member operation for the legacy {@code getJobCheckpoint} request.
     *
     * @param jobId legacy job identifier
     * @param restoreModeCode wire restore mode code
     * @return engine operation for the member protocol
     */
    Operation getJobCheckpoint(long jobId, int restoreModeCode);

    /**
     * Creates the member operation for the legacy {@code getJobDetailStatus} request.
     *
     * @param jobId legacy job identifier
     * @return engine operation for the member protocol
     */
    Operation getJobDetailStatus(long jobId);

    /**
     * Creates the member operation for the legacy {@code getJobInfo} request.
     *
     * @param jobId legacy job identifier
     * @return engine operation for the member protocol
     */
    Operation getJobInfo(long jobId);

    /**
     * Creates the member operation for the legacy {@code getJobMetrics} request.
     *
     * @param jobId legacy job identifier
     * @return engine operation for the member protocol
     */
    Operation getJobMetrics(long jobId);

    /**
     * Creates the member operation for the legacy {@code getJobStatus} request.
     *
     * @param jobId legacy job identifier
     * @return engine operation for the member protocol
     */
    Operation getJobStatus(long jobId);

    /**
     * Creates the member operation for the legacy {@code getRunningJobMetrics} request.
     *
     * @return engine operation for the member protocol
     */
    Operation getRunningJobMetrics();

    /**
     * Creates the member operation for the legacy {@code listJobStatus} request.
     *
     * @return engine operation for the member protocol
     */
    Operation listJobStatus();

    /**
     * Creates the member operation for the legacy {@code printMessage} request.
     *
     * @param message message payload
     * @return engine operation for the member protocol
     */
    Operation printMessage(String message);

    /**
     * Creates the member operation for the legacy {@code savePointJob} request.
     *
     * @param jobId legacy job identifier
     * @return engine operation for the member protocol
     */
    Operation savePointJob(long jobId);

    /**
     * Creates the member operation for the legacy {@code submitJob} request.
     *
     * @param jobId legacy job identifier
     * @param job serialized 3.1 job descriptor
     * @param startWithSavepoint whether to restore the job from its savepoint
     * @return engine operation for the member protocol
     */
    Operation submitJob(long jobId, Data job, boolean startWithSavepoint);

    /**
     * Creates the member operation for the legacy {@code uploadConnectorJar} request.
     *
     * @param jobId legacy job identifier
     * @param connectorJar legacy serialized connector JAR
     * @return engine operation for the member protocol
     */
    Operation uploadConnectorJar(long jobId, Data connectorJar);

    /**
     * Creates the member operation for the legacy {@code waitForJobComplete} request.
     *
     * @param jobId legacy job identifier
     * @return engine operation for the member protocol
     */
    Operation waitForJobComplete(long jobId);
}
