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

import org.apache.seatunnel.engine.cluster.MemberEndpoint;
import org.apache.seatunnel.engine.core.job.ConnectorJar;
import org.apache.seatunnel.engine.core.job.ConnectorJarIdentifier;

/** Transfers connector archives between the coordinator and members in the same cluster. */
public interface ConnectorArtifactGateway {
    /**
     * Sends an archive and waits for the member to handle the request. The member may have a
     * coordinator-only role in which case there is no worker cache to populate.
     *
     * @param target advertised member endpoint observed by the coordinator
     * @param archive connector or common plugin bytes and identity
     * @param identifier assignment of the archive to a storage location
     */
    void install(MemberEndpoint target, ConnectorJar archive, ConnectorJarIdentifier identifier);

    /**
     * Requests deletion from a member's worker cache. Returning means the request was submitted; it
     * does not acknowledge file deletion. Members can leave after discovery.
     *
     * @param target advertised endpoint to notify
     * @param identifier assigned path of the archive to release
     */
    void requestDeletion(MemberEndpoint target, ConnectorJarIdentifier identifier);
}
