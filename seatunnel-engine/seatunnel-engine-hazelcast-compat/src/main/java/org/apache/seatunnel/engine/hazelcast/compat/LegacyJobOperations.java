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
public interface LegacyJobOperations extends LegacyClientRequests<Operation> {

    /** Implemented by each SeaTunnel Hazelcast member that accepts legacy client traffic. */
    interface Provider {
        /** @return this member's immutable bindings to engine operation implementations */
        LegacyJobOperations legacyJobOperations();
    }

    /** {@inheritDoc} */
    @Override
    Operation cancelJob(long jobId, boolean force);

    /** {@inheritDoc} */
    @Override
    Operation getCheckpointHistory(long jobId, Integer pipelineId, int limit, int statusOrdinal);

    /** {@inheritDoc} */
    @Override
    Operation getCheckpointOverview(long jobId);

    /** {@inheritDoc} */
    @Override
    Operation getClusterHealthMetrics();

    /** {@inheritDoc} */
    @Override
    Operation getJobCheckpoint(long jobId, int restoreModeCode);

    /** {@inheritDoc} */
    @Override
    Operation getJobDetailStatus(long jobId);

    /** {@inheritDoc} */
    @Override
    Operation getJobInfo(long jobId);

    /** {@inheritDoc} */
    @Override
    Operation getJobMetrics(long jobId);

    /** {@inheritDoc} */
    @Override
    Operation getJobStatus(long jobId);

    /** {@inheritDoc} */
    @Override
    Operation getRunningJobMetrics();

    /** {@inheritDoc} */
    @Override
    Operation listJobStatus();

    /** {@inheritDoc} */
    @Override
    Operation printMessage(String message);

    /** {@inheritDoc} */
    @Override
    Operation savePointJob(long jobId);

    /** {@inheritDoc} */
    @Override
    Operation submitJob(long jobId, Data job, boolean startWithSavepoint);

    /** {@inheritDoc} */
    @Override
    Operation uploadConnectorJar(long jobId, Data connectorJar);

    /** {@inheritDoc} */
    @Override
    Operation waitForJobComplete(long jobId);
}
