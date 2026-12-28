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

package org.apache.seatunnel.engine.server.cluster;

import org.apache.seatunnel.common.utils.RetryUtils;
import org.apache.seatunnel.engine.common.Constant;
import org.apache.seatunnel.engine.common.exception.SeaTunnelEngineException;

import com.hazelcast.spi.impl.NodeEngine;

import java.util.Objects;
import java.util.function.BooleanSupplier;

/**
 * Leadership from the Hazelcast master address.
 *
 * <p>This is the unchanged behaviour of {@code SeaTunnelServer.isMasterNode}, moved behind {@link
 * LeadershipSource}: retry while the cluster has no master yet and this node is still running, then
 * compare the bound address with the master address. A node that stops during the wait answers
 * false instead of retrying for the full budget.
 */
public final class HazelcastLeadershipSource implements LeadershipSource {

    private final NodeEngine nodeEngine;
    private final BooleanSupplier running;

    /**
     * Creates the source for one node.
     *
     * @param nodeEngine Hazelcast node the question is asked for
     * @param running tells whether the node is still running, so shutdown does not wait for a
     *     master that may never be elected
     */
    public HazelcastLeadershipSource(NodeEngine nodeEngine, BooleanSupplier running) {
        this.nodeEngine = Objects.requireNonNull(nodeEngine, "nodeEngine");
        this.running = Objects.requireNonNull(running, "running");
    }

    @Override
    public boolean isLeader() {
        try {
            return Boolean.TRUE.equals(
                    RetryUtils.retryWithException(
                            () -> nodeEngine.getThisAddress().equals(nodeEngine.getMasterAddress()),
                            new RetryUtils.RetryMaterial(
                                    Constant.OPERATION_RETRY_TIME,
                                    true,
                                    exception ->
                                            running.getAsBoolean()
                                                    && exception instanceof NullPointerException,
                                    Constant.OPERATION_RETRY_SLEEP)));
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            return false;
        } catch (Exception e) {
            throw new SeaTunnelEngineException("cluster have no master node", e);
        }
    }
}
