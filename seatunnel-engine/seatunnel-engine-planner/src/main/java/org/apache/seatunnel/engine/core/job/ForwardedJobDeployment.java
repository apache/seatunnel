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

import org.apache.seatunnel.common.utils.TemporaryClassLoaderContext;
import org.apache.seatunnel.engine.common.config.JobSettings;
import org.apache.seatunnel.engine.core.classloader.ClassLoaderService;
import org.apache.seatunnel.engine.core.dag.logical.JobGraph;
import org.apache.seatunnel.engine.core.dag.logical.JobGraphVertex;
import org.apache.seatunnel.engine.serializer.api.DeploymentPayloadCodec;

import java.net.URL;
import java.util.Set;

/** Converts an accepted submission between the member protocol and the local persistence format. */
public final class ForwardedJobDeployment {
    private ForwardedJobDeployment() {}

    /**
     * Encodes the envelope, graph topology and each vertex in the target format. The job identity,
     * original creation time, restore source and ordered vertex classpaths survive the round trip.
     * A connector class loader stays acquired until its vertex has been encoded.
     *
     * @param payload complete job deployment encoded with {@code source}
     * @param source codec used by the incoming submission
     * @param target codec selected for forwarding or coordinator storage
     * @param classLoaders local provider of the job's connector class loaders
     * @return a complete deployment with all nested payloads encoded using {@code target}
     */
    public static byte[] transcode(
            byte[] payload,
            DeploymentPayloadCodec source,
            DeploymentPayloadCodec target,
            ClassLoaderService classLoaders) {
        JobDeployment incoming = source.decode(payload, JobDeployment.class, null);
        if (incoming.logicalVertexPayloads.size() != incoming.logicalVertexJarsList.size()) {
            throw new IllegalArgumentException(
                    "Each submitted vertex must identify its connector classpath");
        }
        JobDeployment result = new JobDeployment();
        result.jobId = incoming.jobId;
        result.jobName = incoming.jobName;
        result.createTime = incoming.createTime;
        result.restoreMode = incoming.restoreMode;
        result.restoreSourceJobId = incoming.restoreSourceJobId;
        result.isStartWithSavePoint = incoming.isStartWithSavePoint;
        result.jobConfig = jobSettings(incoming.jobConfig);
        result.pluginJarsUrls = incoming.pluginJarsUrls;
        result.connectorJarIdentifiers = incoming.connectorJarIdentifiers;

        JobGraph<?, ?> descriptor = source.decode(incoming.logicalDagPayload, JobGraph.class, null);
        result.logicalDagPayload =
                target.encode(descriptor.descriptor(jobSettings(descriptor.getJobConfig())));
        for (int i = 0; i < incoming.logicalVertexPayloads.size(); i++) {
            Set<URL> jars = incoming.logicalVertexJarsList.get(i);
            ClassLoader loader = classLoaders.getClassLoader(incoming.jobId, jars);
            try (TemporaryClassLoaderContext ignored = TemporaryClassLoaderContext.of(loader)) {
                JobGraphVertex vertex =
                        source.decode(
                                incoming.logicalVertexPayloads.get(i),
                                JobGraphVertex.class,
                                loader);
                result.logicalVertexPayloads.add(
                        target.encode(
                                new JobGraphVertex(
                                        vertex.getVertexId(),
                                        vertex.getAction(),
                                        vertex.getParallelism())));
                result.logicalVertexJarsList.add(jars);
            } finally {
                classLoaders.releaseClassLoader(incoming.jobId, jars);
            }
        }
        return target.encode(result);
    }

    private static JobSettings jobSettings(JobSettings incoming) {
        if (incoming == null) {
            return null;
        }
        JobSettings settings = new JobSettings();
        settings.setName(incoming.getName());
        settings.setJobContext(incoming.getJobContext());
        settings.setEnvOptions(incoming.getEnvOptions());
        return settings;
    }
}
