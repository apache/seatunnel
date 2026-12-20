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

import org.apache.seatunnel.engine.server.operation.CheckRunningJobJarsOperation;
import org.apache.seatunnel.engine.server.utils.NodeEngineUtil;

import com.hazelcast.cluster.Address;
import com.hazelcast.cluster.Member;
import com.hazelcast.internal.json.Json;
import com.hazelcast.internal.json.JsonArray;
import com.hazelcast.internal.json.JsonObject;
import com.hazelcast.spi.impl.InternalCompletableFuture;
import com.hazelcast.spi.impl.NodeEngineImpl;
import lombok.extern.slf4j.Slf4j;

import java.util.LinkedHashMap;
import java.util.Map;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;

/** Reports, per cluster member, the jars of running jobs that the member cannot find. */
@Slf4j
public class ConnectorJarCheckService extends BaseService {

    static final String HOST = "host";
    static final String PORT = "port";
    static final String MISSING_JARS = "missingJars";
    static final String ERROR = "error";

    /** Each member reads the running jobs and looks at their jar files, so allow for that. */
    static final int TIMEOUT_SECONDS = 10;

    public ConnectorJarCheckService(NodeEngineImpl nodeEngine) {
        super(nodeEngine);
    }

    public JsonArray checkConnectorJars() {
        Map<Address, InternalCompletableFuture<Object>> futures = new LinkedHashMap<>();
        for (Member member : nodeEngine.getHazelcastInstance().getCluster().getMembers()) {
            Address address = member.getAddress();
            try {
                futures.put(
                        address,
                        NodeEngineUtil.sendOperationToMemberNode(
                                nodeEngine, new CheckRunningJobJarsOperation(), address));
            } catch (Exception e) {
                log.error("Failed to send the connector jar check to {}", address, e);
                futures.put(address, null);
            }
        }
        return collect(futures, TIMEOUT_SECONDS);
    }

    /**
     * Collects the answers under one shared deadline. A member that does not answer is listed with
     * an {@code error} marker and no {@code missingJars}, so it is not mistaken for a member that
     * has every jar.
     */
    JsonArray collect(Map<Address, InternalCompletableFuture<Object>> futures, int timeoutSeconds) {
        long deadlineNanos = System.nanoTime() + TimeUnit.SECONDS.toNanos(timeoutSeconds);
        JsonArray members = new JsonArray();
        for (Map.Entry<Address, InternalCompletableFuture<Object>> entry : futures.entrySet()) {
            Address address = entry.getKey();
            InternalCompletableFuture<Object> future = entry.getValue();
            JsonObject member =
                    new JsonObject().add(HOST, address.getHost()).add(PORT, address.getPort());
            members.add(member);
            if (future == null) {
                member.add(ERROR, "dispatch-failure");
                continue;
            }
            if (Thread.currentThread().isInterrupted()) {
                future.cancel(false);
                member.add(ERROR, "interrupted");
                continue;
            }
            long remainingNanos = Math.max(1L, deadlineNanos - System.nanoTime());
            try {
                String answer = (String) future.get(remainingNanos, TimeUnit.NANOSECONDS);
                member.add(MISSING_JARS, Json.parse(answer).asArray());
            } catch (TimeoutException e) {
                log.warn(
                        "Timeout after {}s waiting for the connector jar check of {}",
                        timeoutSeconds,
                        address);
                future.cancel(false);
                member.add(ERROR, "timeout");
            } catch (InterruptedException e) {
                future.cancel(false);
                Thread.currentThread().interrupt();
                member.add(ERROR, "interrupted");
            } catch (ExecutionException | RuntimeException e) {
                // also a member of a release that does not know this check
                log.error("Failed to get the connector jar check of {}", address, e);
                member.add(ERROR, "execution-failure");
            }
        }
        return members;
    }
}
