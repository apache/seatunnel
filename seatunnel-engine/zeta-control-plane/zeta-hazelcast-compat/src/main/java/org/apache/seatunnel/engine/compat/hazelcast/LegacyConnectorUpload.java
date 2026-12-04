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

package org.apache.seatunnel.engine.compat.hazelcast;

import org.apache.seatunnel.engine.core.job.ConnectorJar;
import org.apache.seatunnel.engine.core.job.ConnectorJarIdentifier;
import org.apache.seatunnel.engine.serializer.api.DeploymentPayloadCodec;

import com.hazelcast.internal.serialization.Data;

/**
 * Binary entry point for SeaTunnel 3.1.0 callers that pass an encoded connector archive directly.
 */
public abstract class LegacyConnectorUpload {
    /** @return the codec bound to this member's deployment payload format */
    protected abstract DeploymentPayloadCodec legacyUploadCodec();

    /**
     * Stores the decoded archive on behalf of a job.
     *
     * @param jobId submitting job
     * @param archive decoded connector or plugin archive
     * @return the identifier clients include in the deployment
     */
    public abstract ConnectorJarIdentifier storeArchive(
            long jobId, ConnectorJar archive);

    /**
     * Decodes one original Data payload before delegating to the archive-based path.
     *
     * @param jobId submitting job
     * @param archive encoded with this member's legacy serializer factory IDs
     * @return the storage identifier returned by the engine
     */
    public ConnectorJarIdentifier storageConnectorJarFile(long jobId, Data archive) {
        return storeArchive(
                jobId,
                legacyUploadCodec()
                        .decode(
                                archive.toByteArray(),
                                ConnectorJar.class,
                                ConnectorJar.class.getClassLoader()));
    }
}
