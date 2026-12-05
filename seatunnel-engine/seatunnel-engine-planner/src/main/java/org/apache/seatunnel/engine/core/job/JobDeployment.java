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

package org.apache.seatunnel.engine.core.job;

import org.apache.seatunnel.engine.common.config.JobSettings;
import org.apache.seatunnel.engine.core.dag.logical.JobGraph;
import org.apache.seatunnel.engine.serializer.api.DeploymentPayloadCodec;

import lombok.NonNull;

import java.io.Serializable;
import java.net.URL;
import java.util.ArrayList;
import java.util.List;
import java.util.Set;

/**
 * Submission metadata used to plan, restore and execute a job.
 *
 * <p>The graph structure and each logical vertex are encoded independently. Matching indices in the
 * vertex payload and jar lists identify the class loader needed to decode each vertex. This value
 * owns no class loaders and holds no reference to a running cluster.
 */
public class JobDeployment implements Serializable {
    private static final long serialVersionUID = 1L;

    long jobId;

    String jobName;

    boolean isStartWithSavePoint;

    RestoreMode restoreMode = RestoreMode.NONE;

    Long restoreSourceJobId;

    long createTime;

    byte[] logicalDagPayload;

    final List<byte[]> logicalVertexPayloads = new ArrayList<>();

    final List<Set<URL>> logicalVertexJarsList = new ArrayList<>();

    JobSettings jobConfig;

    List<URL> pluginJarsUrls;

    // List<URL> pluginJarsUrls is a collection of paths stored on the engine for all connector Jar
    // packages and third-party Jar packages that the connector relies on.
    // All storage paths come from the unique identifier obtained after uploading the Jar package
    // through the client.
    // List<ConnectorJarIdentifier> represents the set of the unique identifier of a Jar package
    // file,
    // which contains more information about the Jar package file, including the name of the
    // connector plugin using the current Jar, the type of the current Jar package, and so on.
    // TODO: Only use List<ConnectorJarIdentifier> to save more information about the Jar package,
    // including the storage path of the Jar package on the server.
    List<ConnectorJarIdentifier> connectorJarIdentifiers;

    /** Allows wire adapters to populate a description while reading a submission. */
    protected JobDeployment() {}

    /** Captures the DAG and its plugin-owned vertices as independently decodable payloads. */
    public JobDeployment(
            long jobId,
            String jobName,
            RestoreMode restoreMode,
            Long restoreSourceJobId,
            @NonNull JobGraph<?, ?> logicalDag,
            @NonNull List<URL> pluginJarsUrls,
            @NonNull List<ConnectorJarIdentifier> connectorJarIdentifiers,
            DeploymentPayloadCodec codec) {
        this.createTime = System.currentTimeMillis();
        this.jobId = jobId;
        this.jobName = jobName;
        this.restoreMode = restoreMode == null ? RestoreMode.NONE : restoreMode;
        this.restoreSourceJobId = restoreSourceJobId;
        this.isStartWithSavePoint = this.restoreMode == RestoreMode.SAVEPOINT;
        logicalDag
                .getLogicalVertexMap()
                .forEach(
                        (k, v) -> {
                            logicalVertexPayloads.add(codec.encode(v));
                            logicalVertexJarsList.add(v.getAction().getJarUrls());
                        });
        this.logicalDagPayload = codec.encode(logicalDag.descriptor());
        this.jobConfig = logicalDag.getJobConfig();
        this.pluginJarsUrls = pluginJarsUrls;
        this.connectorJarIdentifiers = connectorJarIdentifiers;
    }

    public long getJobId() {
        return jobId;
    }

    public boolean isStartWithSavePoint() {
        return isStartWithSavePoint;
    }

    public RestoreMode getRestoreMode() {
        return restoreMode;
    }

    public Long getRestoreSourceJobId() {
        return restoreSourceJobId;
    }

    public boolean isRestoreJob() {
        return restoreMode != null && restoreMode.isRestore();
    }

    public long getCreateTime() {
        return createTime;
    }

    public String getJobName() {
        return jobName;
    }

    /**
     * Returns the encoded DAG descriptor. Its logical vertices are carried separately and restored
     * with their respective connector class loaders. Treat the returned bytes as read-only.
     */
    public byte[] getLogicalDagPayload() {
        return logicalDagPayload;
    }

    public JobSettings getJobConfig() {
        return jobConfig;
    }

    public List<URL> getPluginJarsUrls() {
        return pluginJarsUrls;
    }

    public List<ConnectorJarIdentifier> getPluginJarIdentifiers() {
        return connectorJarIdentifiers;
    }

    /**
     * Returns the encoded vertices in the same order as {@link #getLogicalVertexJarsList()}. Each
     * list entry must be decoded using the job class loader for the corresponding jar set.
     */
    public List<byte[]> getLogicalVertexPayloads() {
        return logicalVertexPayloads;
    }

    public List<Set<URL>> getLogicalVertexJarsList() {
        return logicalVertexJarsList;
    }
}
