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
package org.apache.seatunnel.engine.server.rest.service;

import org.apache.seatunnel.common.utils.JsonUtils;
import org.apache.seatunnel.engine.common.exception.SeaTunnelEngineException;
import org.apache.seatunnel.engine.server.resourcemanager.opeartion.DrainWorkerOperation;
import org.apache.seatunnel.engine.server.rest.RestConstant;
import org.apache.seatunnel.engine.server.utils.NodeEngineUtil;

import com.hazelcast.cluster.Address;
import com.hazelcast.cluster.Member;
import com.hazelcast.internal.json.Json;
import com.hazelcast.internal.json.JsonObject;
import com.hazelcast.spi.impl.NodeEngineImpl;

import java.util.Map;
import java.util.concurrent.CompletionException;

/** Starts or ends the drain of a worker through the active master. */
public class DrainWorkerService extends BaseService {

    public DrainWorkerService(NodeEngineImpl nodeEngine) {
        super(nodeEngine);
    }

    public JsonObject drainWorker(byte[] requestBody) {
        Map<String, Object> params = JsonUtils.toMap(requestHandle(requestBody));
        Object worker = params.get(RestConstant.WORKER);
        if (!(worker instanceof String) || ((String) worker).isEmpty()) {
            throw new IllegalArgumentException(
                    "\"" + RestConstant.WORKER + "\" must be the host:port of a worker.");
        }
        Object draining = params.get(RestConstant.DRAINING);
        if (draining != null && !(draining instanceof Boolean)) {
            throw new IllegalArgumentException(
                    "\"" + RestConstant.DRAINING + "\" must be true or false.");
        }
        // The address is taken from the member list, so the request text is never resolved.
        Address target =
                nodeEngine.getClusterService().getMembers().stream()
                        .map(Member::getAddress)
                        .filter(
                                address ->
                                        worker.equals(address.getHost() + ":" + address.getPort()))
                        .findFirst()
                        .orElseThrow(
                                () ->
                                        new IllegalArgumentException(
                                                "No member of this cluster has that address."));
        Address master = nodeEngine.getMasterAddress();
        if (master == null) {
            throw new SeaTunnelEngineException("The cluster has no master at the moment.");
        }
        try {
            String result =
                    NodeEngineUtil.<String>sendOperationToMemberNode(
                                    nodeEngine,
                                    new DrainWorkerOperation(
                                            target, draining == null || (Boolean) draining),
                                    master)
                            .join();
            return Json.parse(result).asObject();
        } catch (CompletionException e) {
            if (e.getCause() instanceof IllegalArgumentException) {
                throw (IllegalArgumentException) e.getCause();
            }
            throw e;
        }
    }
}
