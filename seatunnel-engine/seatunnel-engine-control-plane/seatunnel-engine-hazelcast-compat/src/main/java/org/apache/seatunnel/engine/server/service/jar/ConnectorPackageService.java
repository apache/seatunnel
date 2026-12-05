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

package org.apache.seatunnel.engine.server.service.jar;

import org.apache.seatunnel.engine.core.job.ConnectorJar;
import org.apache.seatunnel.engine.core.job.ConnectorJarIdentifier;
import org.apache.seatunnel.engine.serializer.api.DeploymentPayloadCodec;
import org.apache.seatunnel.engine.server.SeaTunnelServer;

import com.hazelcast.internal.serialization.Data;

/** Released member API for connector uploads encoded with the 3.1.0 serializer. */
public class ConnectorPackageService extends JobConnectorPackages {
    private final DeploymentPayloadCodec codec;

    public ConnectorPackageService(SeaTunnelServer member) {
        super(member);
        codec = member.getMemberBindings().payloadCodec();
    }

    public ConnectorJarIdentifier storageConnectorJarFile(long jobId, Data archive) {
        return storeArchive(
                jobId,
                codec.decode(
                        archive.toByteArray(),
                        ConnectorJar.class,
                        ConnectorJar.class.getClassLoader()));
    }
}
