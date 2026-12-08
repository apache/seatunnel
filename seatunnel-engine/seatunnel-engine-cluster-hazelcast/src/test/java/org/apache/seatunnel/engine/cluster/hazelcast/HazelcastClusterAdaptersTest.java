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

package org.apache.seatunnel.engine.cluster.hazelcast;

import org.apache.seatunnel.engine.cluster.event.EventBuffer;
import org.apache.seatunnel.engine.cluster.event.EventBufferBatch;
import org.apache.seatunnel.engine.cluster.identity.CoordinatorIdentity;
import org.apache.seatunnel.engine.cluster.membership.WorkerMember;
import org.apache.seatunnel.engine.cluster.serialization.TaskPayloadSerializer;

import org.junit.jupiter.api.Test;

import com.hazelcast.cluster.Member;
import com.hazelcast.config.Config;
import com.hazelcast.core.Hazelcast;
import com.hazelcast.core.HazelcastInstance;
import com.hazelcast.instance.impl.HazelcastInstanceImpl;
import com.hazelcast.instance.impl.HazelcastInstanceProxy;
import com.hazelcast.internal.serialization.SerializationService;

import java.io.IOException;
import java.net.ServerSocket;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.TimeUnit;
import java.util.function.BooleanSupplier;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

class HazelcastClusterAdaptersTest {

    @Test
    void coordinatorIdentityFollowsTheHazelcastMaster() {
        HazelcastInstance instance = newInstance();
        try {
            await(() -> instance.getCluster().getMembers().size() == 1);
            HazelcastCoordinatorIdentity identity = new HazelcastCoordinatorIdentity(instance);

            await(identity::isCoordinator);

            assertTrue(identity.isCoordinator());
            assertEquals(CoordinatorIdentity.NO_EPOCH, identity.epoch());
            assertFalse(identity.supportsFencing());
        } finally {
            instance.shutdown();
        }
    }

    @Test
    void membershipExposesTheLocalDataMember() {
        HazelcastInstance instance = newInstance();
        try {
            await(() -> instance.getCluster().getMembers().size() == 1);
            try (HazelcastWorkerMembership membership = new HazelcastWorkerMembership(instance)) {
                Member local = instance.getCluster().getLocalMember();
                String workerId = String.valueOf(local.getAddress());

                WorkerMember worker = membership.member(workerId).orElseThrow(AssertionError::new);

                assertEquals(1, membership.members().size());
                assertEquals(workerId, worker.getWorkerId());
                assertEquals(local.getUuid().toString(), worker.getProcessInstanceId());
            }
        } finally {
            instance.shutdown();
        }
    }

    @Test
    void idGeneratorHandsOutIncreasingClusterIds() {
        HazelcastInstance instance = newInstance();
        try {
            await(() -> instance.getCluster().getMembers().size() == 1);
            HazelcastEngineIdGenerator generator = new HazelcastEngineIdGenerator(instance);

            long first = generator.newId();
            long second = generator.newId();

            assertTrue(second > first);
            assertTrue(first >= 0);
        } finally {
            instance.shutdown();
        }
    }

    @Test
    void eventBufferReadsBackWhatWasAppended() {
        HazelcastInstance instance = newInstance();
        try {
            await(() -> instance.getCluster().getMembers().size() == 1);
            EventBuffer<String> buffer =
                    new HazelcastEventBufferFactory(instance)
                            .create("event-buffer-" + UUID.randomUUID(), 2048);

            buffer.add("first");
            buffer.add("second");
            await(() -> buffer.tailSequence() >= 1);

            EventBufferBatch<String> batch =
                    buffer.readMany(buffer.headSequence(), 0, EventBuffer.MAX_BATCH_SIZE);
            List<String> events = new ArrayList<>();
            batch.forEach(events::add);

            assertEquals(2, batch.size());
            assertEquals(2, batch.readCount());
            assertEquals(Arrays.asList("first", "second"), events);
        } finally {
            instance.shutdown();
        }
    }

    @Test
    void taskPayloadSerializerKeepsTheHazelcastPayloadBytes() {
        HazelcastInstance instance = newInstance();
        try {
            await(() -> instance.getCluster().getMembers().size() == 1);
            HazelcastInstanceImpl member =
                    instance instanceof HazelcastInstanceProxy
                            ? ((HazelcastInstanceProxy) instance).getOriginal()
                            : (HazelcastInstanceImpl) instance;
            SerializationService serializationService = member.getSerializationService();
            TaskPayloadSerializer serializer =
                    new HazelcastTaskPayloadSerializer(serializationService);

            byte[] payload = serializer.serialize("task-payload");

            assertArrayEquals(serializationService.toData("task-payload").toByteArray(), payload);
            assertEquals("task-payload", serializer.deserialize(payload));
        } finally {
            instance.shutdown();
        }
    }

    private static HazelcastInstance newInstance() {
        Config config = new Config();
        config.setClusterName("cluster-adapter-" + UUID.randomUUID());
        config.setProperty("hazelcast.logging.type", "none");
        config.setProperty("hazelcast.shutdownhook.enabled", "false");
        config.getJetConfig().setEnabled(false);
        config.getNetworkConfig().setPort(freePort());
        config.getNetworkConfig().getJoin().getMulticastConfig().setEnabled(false);
        config.getNetworkConfig().getJoin().getTcpIpConfig().setEnabled(false);
        return Hazelcast.newHazelcastInstance(config);
    }

    private static int freePort() {
        try (ServerSocket socket = new ServerSocket(0)) {
            return socket.getLocalPort();
        } catch (IOException e) {
            throw new IllegalStateException("Could not find a free port", e);
        }
    }

    private static void await(BooleanSupplier condition) {
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(30);
        while (!condition.getAsBoolean() && System.nanoTime() < deadline) {
            try {
                TimeUnit.MILLISECONDS.sleep(20);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                throw new IllegalStateException("Interrupted while waiting", e);
            }
        }
        assertTrue(condition.getAsBoolean(), "Condition not reached before the deadline");
    }
}
