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

package org.apache.seatunnel.engine.server.rest;

import org.apache.seatunnel.engine.cluster.serialization.TaskPayloadSerializer;
import org.apache.seatunnel.engine.common.config.SeaTunnelConfig;
import org.apache.seatunnel.engine.common.utils.concurrent.CompletableFuture;
import org.apache.seatunnel.engine.core.classloader.ClassLoaderService;
import org.apache.seatunnel.engine.core.job.JobDAGInfo;
import org.apache.seatunnel.engine.core.job.JobImmutableInformation;
import org.apache.seatunnel.engine.core.job.JobPipelineCheckpointData;
import org.apache.seatunnel.engine.core.job.RestoreMode;
import org.apache.seatunnel.engine.server.CoordinatorHost;
import org.apache.seatunnel.engine.server.common.statestore.EngineStateStores;
import org.apache.seatunnel.engine.server.observability.RealtimeMetricsService;

import com.hazelcast.cluster.Address;
import com.hazelcast.internal.serialization.Data;
import io.prometheus.client.Collector.MetricFamilySamples;

import java.util.Collection;
import java.util.Enumeration;
import java.util.List;
import java.util.Map;

/**
 * Node services the REST layer uses.
 *
 * <p>The REST services were written against a Hazelcast {@code NodeEngineImpl}. They only need the
 * node's identity, its state stores, a payload codec and a set of coordinator reads and commands,
 * so naming that set here lets the same servlets run on a quorum controller.
 *
 * <p>Reads and commands that need the active coordinator return {@code null} from {@link
 * #coordinatorHost(boolean)} when this node does not lead; the plane-specific implementation then
 * forwards them over its own transport.
 */
public interface RestNodeContext {

    /** @return the node's own address */
    Address localAddress();

    /** @return the active coordinator address, or {@code null} when none is known yet */
    Address masterAddress();

    /** @return addresses of the live members */
    Collection<Address> memberAddresses();

    /** @return tags of this node */
    Map<String, String> localMemberTags();

    /**
     * Replaces the tags of this node.
     *
     * @param tags new tag set
     */
    void updateLocalTags(Map<String, String> tags);

    /** @return the HTTP port of this node, or {@code -1} when it serves no REST endpoint */
    int httpPort();

    /** @return whether the node runs on the Hazelcast control plane */
    boolean isHazelcast();

    /** @return whether this node currently owns the coordinator role */
    boolean isCoordinator();

    /** @return engine configuration of this node */
    SeaTunnelConfig seaTunnelConfig();

    /** @return state stores of this node */
    EngineStateStores stateStores();

    /** @return class loader service used to load connector jars */
    ClassLoaderService classLoaderService();

    /**
     * Returns the coordinator host this node provides.
     *
     * @param shouldBeMaster whether the caller needs the active coordinator
     * @return the host, or {@code null} when this node must forward the call
     */
    CoordinatorHost coordinatorHost(boolean shouldBeMaster);

    /** @return codec of job payloads on this control plane */
    TaskPayloadSerializer taskPayloadSerializer();

    /**
     * Decodes a job description.
     *
     * @param data serialized job description
     * @return the job description
     */
    JobImmutableInformation deserializeJob(Data data);

    /**
     * Reads only the name and create time of a serialized job description.
     *
     * <p>Listing jobs does not need the DAG, so a plane whose wire format allows it can answer from
     * the first fields instead of decoding the whole description.
     *
     * @param data serialized job description
     * @return the metadata, or {@code null} when this plane cannot decode it cheaply
     */
    default JobBasicMetadata decodeJobBasicMetadata(Data data) {
        return null;
    }

    /**
     * Serializes a job description for submission.
     *
     * @param job job description
     * @return bytes in the codec of this control plane
     */
    byte[] serializeJob(JobImmutableInformation job);

    /** Name and create time read from the header of a job description. */
    final class JobBasicMetadata {
        private final String jobName;
        private final long createTime;

        public JobBasicMetadata(String jobName, long createTime) {
            this.jobName = jobName;
            this.createTime = createTime;
        }

        public String getJobName() {
            return jobName;
        }

        public long getCreateTime() {
            return createTime;
        }
    }

    /** @return a cluster-unique job id */
    long newJobId();

    /**
     * Reads the latest checkpoint data of a job.
     *
     * @param jobId source job id
     * @param mode restore mode
     * @return checkpoint data
     */
    List<JobPipelineCheckpointData> checkpointData(long jobId, RestoreMode mode);

    /**
     * Reads the status of a job.
     *
     * @param jobId job id
     * @return status ordinal
     */
    int jobStatus(long jobId);

    /**
     * Returns whether a job should still be listed as running.
     *
     * @param jobId job id
     * @return true when the job has not reached an end state
     */
    boolean shouldShowAsRunningJob(long jobId);

    /**
     * Renders the metrics of a job.
     *
     * @param jobId job id
     * @return metrics JSON
     */
    String jobMetricsJson(long jobId);

    /**
     * Renders the diagnostics of a job.
     *
     * @param jobId job id
     * @return diagnostics text, or {@code null} when none are available
     */
    String jobDiagnostics(long jobId);

    /**
     * Reads the runtime DAG of a job.
     *
     * @param jobId job id
     * @return DAG information, or {@code null} when the job is not running
     */
    JobDAGInfo jobInfo(long jobId);

    /**
     * Reads the cluster overview.
     *
     * @param tags worker tags the caller is interested in
     * @return overview information
     */
    Object overview(Map<String, String> tags);

    /**
     * Reads the pending job diagnostics.
     *
     * @param tags worker tags
     * @param jobId optional job filter
     * @param limit maximum number of entries
     * @return pending job response
     */
    Object pendingJobs(Map<String, String> tags, Long jobId, int limit);

    /**
     * Renders the runtime task-to-vertex mapping of a job.
     *
     * @param jobId job id
     * @return mapping JSON
     */
    String taskMappingJson(long jobId);

    /** @return worker resource snapshot */
    Object workerResources();

    /**
     * Reads the health metrics of one member.
     *
     * @param address member address
     * @return future of the rendered metrics
     */
    CompletableFuture<String> healthMetrics(Address address);

    /**
     * Reads the HTTP port of one member.
     *
     * @param address member address
     * @return HTTP port
     */
    int nodeHttpPort(Address address);

    /**
     * Cancels or stops a job.
     *
     * @param jobId job id
     * @param force whether to stop instead of cancel
     */
    void cancelJob(long jobId, boolean force);

    /**
     * Triggers a savepoint and stops a job.
     *
     * @param jobId job id
     */
    void savePointJob(long jobId);

    /**
     * Submits a job description.
     *
     * @param job job description
     */
    void submitJob(JobImmutableInformation job);

    /** @return the metric families this node exports */
    Enumeration<MetricFamilySamples> metricFamilySamples();

    /**
     * Returns the real-time metrics service of this node.
     *
     * @return the service, or {@code null} when the plane does not provide it
     */
    RealtimeMetricsService realtimeMetricsService();
}
