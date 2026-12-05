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

package org.apache.seatunnel.engine.client;

import org.apache.seatunnel.api.annotation.Experimental;
import org.apache.seatunnel.engine.common.job.JobResult;
import org.apache.seatunnel.engine.common.job.JobStatus;
import org.apache.seatunnel.engine.common.utils.PassiveCompletableFuture;
import org.apache.seatunnel.engine.core.checkpoint.CheckpointHistoryEntry;
import org.apache.seatunnel.engine.core.checkpoint.CheckpointOverview;
import org.apache.seatunnel.engine.core.checkpoint.CheckpointStatus;
import org.apache.seatunnel.engine.core.dag.logical.LogicalDag;
import org.apache.seatunnel.engine.core.job.ConnectorJar;
import org.apache.seatunnel.engine.core.job.ConnectorJarIdentifier;
import org.apache.seatunnel.engine.core.job.JobDAGInfo;
import org.apache.seatunnel.engine.core.job.JobImmutableInformation;
import org.apache.seatunnel.engine.core.job.JobPipelineCheckpointData;
import org.apache.seatunnel.engine.core.job.RestoreMode;

import org.slf4j.Logger;

import java.net.URL;
import java.util.List;
import java.util.Map;

/**
 * Business operations the command line client needs from a control plane.
 *
 * <p>{@link SeaTunnelClient} keeps its public API for both control planes. The Hazelcast control
 * plane speaks the Hazelcast client protocol and the quorum control plane speaks the engine's own
 * gRPC protocol, but the job submission, status, checkpoint and connector-jar operations are the
 * same business calls. They live here once so the two transports only translate the wire form.
 *
 * <p>Every method talks to the current coordinator; implementations follow a coordinator switch
 * without the caller reconnecting.
 */
@Experimental
public interface EngineClient extends AutoCloseable {

    /**
     * Allocates the identity of the next job.
     *
     * <p>Ids are a compatibility contract: a restored job keeps its previous id and the id is also
     * the checkpoint directory name. Both control planes allocate ids from a space that never
     * collides with the other.
     *
     * @return fresh job id
     */
    long getNewJobId();

    /**
     * Builds the immutable description of a submitted job with this control plane's payload format.
     *
     * @param jobId job identity
     * @param jobName display name
     * @param restoreMode restore mode
     * @param restoreSourceJobId job the state is restored from, may be {@code null}
     * @param logicalDag logical plan of the job
     * @param jarUrls jars the job needs
     * @param connectorJarIdentifiers connector jars stored on the coordinator, may be empty
     * @return immutable job description
     */
    JobImmutableInformation createJobImmutableInformation(
            long jobId,
            String jobName,
            RestoreMode restoreMode,
            Long restoreSourceJobId,
            LogicalDag logicalDag,
            List<URL> jarUrls,
            List<ConnectorJarIdentifier> connectorJarIdentifiers);

    /**
     * Submits a job and waits until the coordinator accepted it.
     *
     * @param jobImmutableInformation immutable job description
     */
    void submitJob(JobImmutableInformation jobImmutableInformation);

    /**
     * Waits until the job reaches a terminal state.
     *
     * @param jobId job identity
     * @return the terminal result of the job
     */
    PassiveCompletableFuture<JobResult> waitForJobComplete(long jobId);

    /**
     * Cancels a running job.
     *
     * @param jobId job identity
     * @param force whether the job is stopped without waiting for a checkpoint
     */
    void cancelJob(long jobId, boolean force);

    /**
     * Triggers a savepoint and waits until the job stops.
     *
     * @param jobId job identity
     */
    void savePointJob(long jobId);

    /**
     * Reads the status of one job.
     *
     * @param jobId job identity
     * @return job status
     */
    JobStatus getJobStatus(long jobId);

    /**
     * Reads the status of one job as text, including the status of its tasks.
     *
     * @param jobId job identity
     * @return rendered job detail
     */
    String getJobDetailStatus(long jobId);

    /**
     * Lists every job known to the coordinator.
     *
     * @return rendered job list
     */
    String getAllJobStatus();

    /**
     * Reads the metrics of one job.
     *
     * @param jobId job identity
     * @return rendered metrics
     */
    String getJobMetrics(long jobId);

    /**
     * Reads the metrics of every running job.
     *
     * @return rendered metrics
     */
    String getRunningJobMetrics();

    /**
     * Reads the runtime DAG of one job.
     *
     * @param jobId job identity
     * @return runtime DAG information
     */
    JobDAGInfo getJobInfo(long jobId);

    /**
     * Reads the latest checkpoint data of one job.
     *
     * @param jobId job identity
     * @param restoreMode restore mode used to filter eligible checkpoint types
     * @return checkpoint data per pipeline
     */
    List<JobPipelineCheckpointData> getCheckpointData(long jobId, RestoreMode restoreMode);

    /**
     * Reads the checkpoint overview of one job.
     *
     * @param jobId job identity
     * @return checkpoint overview
     */
    CheckpointOverview getCheckpointOverview(long jobId);

    /**
     * Reads the checkpoint history of one pipeline.
     *
     * @param jobId job identity
     * @param pipelineId pipeline identity, may be {@code null} for every pipeline
     * @param limit maximum number of entries
     * @param status status filter, may be {@code null}
     * @return checkpoint history entries
     */
    List<CheckpointHistoryEntry> getCheckpointHistory(
            long jobId, Integer pipelineId, int limit, CheckpointStatus status);

    /**
     * Stores one connector jar package on the coordinator.
     *
     * @param jobId job the jar belongs to
     * @param connectorJar jar package
     * @return identifier the coordinator assigned to the stored jar
     */
    ConnectorJarIdentifier uploadConnectorJar(long jobId, ConnectorJar connectorJar);

    /**
     * Sends a diagnostic message to the coordinator.
     *
     * @param message message to echo
     * @return the coordinator's answer
     */
    String printMessageToMaster(String message);

    /**
     * Reads the health metrics of the cluster.
     *
     * @return rendered health metrics by node
     */
    Map<String, String> getClusterHealthMetrics();

    /**
     * Reads the health metrics of one node.
     *
     * @param address node address as reported by {@link #getClusterHealthMetrics()}
     * @return rendered health metrics
     */
    String getHealthMetrics(String address);

    /**
     * Returns a logger that carries the transport's context.
     *
     * @param clazz class that logs
     * @return logger for that class
     */
    Logger getLogger(Class<?> clazz);

    /** Releases the transport and every connection it holds. */
    @Override
    void close();
}
