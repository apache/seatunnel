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

package org.apache.seatunnel.engine.server.rest.servlet;

import org.apache.seatunnel.engine.server.SeaTunnelServer;
import org.apache.seatunnel.engine.server.observability.cluster.HazelcastMonitor;
import org.apache.seatunnel.engine.server.operation.GetHazelcastMonitorOperation;
import org.apache.seatunnel.engine.server.utils.NodeEngineUtil;

import com.hazelcast.cluster.Address;
import com.hazelcast.cluster.Member;
import com.hazelcast.internal.json.Json;
import com.hazelcast.internal.json.JsonArray;
import com.hazelcast.internal.json.JsonObject;
import com.hazelcast.spi.impl.NodeEngineImpl;
import lombok.extern.slf4j.Slf4j;

import javax.servlet.http.HttpServletRequest;
import javax.servlet.http.HttpServletResponse;

import java.io.IOException;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.Objects;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;

@Slf4j
public class HazelcastMonitorServlet extends BaseServlet {
    private JsonArray cached;
    private long cachedAt;
    private Address cachedMaster;
    private int membershipVersion;

    public HazelcastMonitorServlet(NodeEngineImpl engine) {
        super(engine);
    }

    @Override
    protected void doGet(HttpServletRequest req, HttpServletResponse resp) throws IOException {
        resp.setHeader("Cache-Control", "no-store");
        JsonArray members = snapshot();
        writeJson(
                resp,
                new JsonObject()
                        .add("now", nodeEngine.getClusterService().getClusterTime())
                        .add("members", members));
    }

    // Only the monitoring page requests this snapshot. Bound concurrent fan-out per HTTP member.
    private synchronized JsonArray snapshot() throws IOException {
        Address master = nodeEngine.getMasterAddress();
        int version = nodeEngine.getClusterService().getMemberListVersion();
        if (cached != null
                && Objects.equals(cachedMaster, master)
                && version == membershipVersion
                && System.nanoTime() - cachedAt < TimeUnit.SECONDS.toNanos(5)) {
            return cached;
        }
        SeaTunnelServer server = nodeEngine.getService(SeaTunnelServer.SERVICE_NAME);
        int seconds =
                server.getSeaTunnelConfig().getEngineConfig().getHealthMetricsTimeoutSeconds();
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(seconds);
        Map<Member, Future<String>> requests = new LinkedHashMap<>();
        for (Member member : nodeEngine.getHazelcastInstance().getCluster().getMembers()) {
            try {
                requests.put(
                        member,
                        NodeEngineUtil.sendOperationToMemberNode(
                                nodeEngine,
                                new GetHazelcastMonitorOperation(),
                                member.getAddress()));
            } catch (RuntimeException e) {
                log.debug("Could not dispatch Hazelcast monitor request to {}", member, e);
                requests.put(member, null);
            }
        }
        cached = collect(requests, deadline);
        cachedMaster = master;
        membershipVersion = version;
        cachedAt = System.nanoTime();
        return cached;
    }

    static JsonArray collect(Map<Member, Future<String>> requests, long deadline)
            throws IOException {
        JsonArray members = new JsonArray();
        for (Map.Entry<Member, Future<String>> entry : requests.entrySet()) {
            Member member = entry.getKey();
            Future<String> future = entry.getValue();
            JsonObject row =
                    new JsonObject().add("address", HazelcastMonitor.address(member.getAddress()));
            members.add(row);
            if (future == null) {
                row.add("error", "dispatch");
                continue;
            }
            try {
                // A slow member must not hide replies that already arrived.
                String payload =
                        future.get(
                                Math.max(1L, deadline - System.nanoTime()), TimeUnit.NANOSECONDS);
                JsonObject sample = Json.parse(payload).asObject();
                if (member.getUuid().toString().equals(sample.getString("uuid", null))) {
                    row.add("sample", sample);
                } else {
                    row.add("error", "replaced");
                }
            } catch (TimeoutException e) {
                future.cancel(false);
                row.add("error", "timeout");
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                throw new IOException("Interrupted while collecting Hazelcast metrics", e);
            } catch (ExecutionException | RuntimeException e) {
                log.debug("Could not read Hazelcast metrics for {}", member, e);
                row.add("error", "unavailable");
            }
        }
        return members;
    }
}
