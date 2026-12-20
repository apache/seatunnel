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

import org.apache.seatunnel.engine.common.Constant;
import org.apache.seatunnel.engine.core.dag.logical.LogicalDag;
import org.apache.seatunnel.engine.core.job.JobImmutableInformation;
import org.apache.seatunnel.engine.core.job.JobInfo;
import org.apache.seatunnel.engine.server.AbstractSeaTunnelServerTest;
import org.apache.seatunnel.engine.server.TestUtils;

import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

import com.hazelcast.cluster.Address;
import com.hazelcast.internal.json.JsonArray;
import com.hazelcast.internal.json.JsonObject;
import com.hazelcast.map.IMap;
import com.hazelcast.spi.impl.InternalCompletableFuture;
import com.hazelcast.spi.impl.NodeEngineImpl;

import java.net.URL;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.concurrent.TimeUnit;

class ConnectorJarCheckServiceTest
        extends AbstractSeaTunnelServerTest<ConnectorJarCheckServiceTest> {

    private static final long JOB_ID = 823_001L;

    @Test
    void testInterruptionReportsEveryRemainingMember() throws Exception {
        Map<Address, InternalCompletableFuture<Object>> futures = new LinkedHashMap<>();
        InternalCompletableFuture<Object> first =
                new InternalCompletableFuture<Object>() {
                    @Override
                    public Object get(long timeout, TimeUnit unit) throws InterruptedException {
                        throw new InterruptedException();
                    }
                };
        InternalCompletableFuture<Object> second = new InternalCompletableFuture<>();
        futures.put(new Address("127.0.0.1", 5801), first);
        futures.put(new Address("127.0.0.1", 5802), second);
        futures.put(new Address("127.0.0.1", 5803), null);
        ConnectorJarCheckService service =
                new ConnectorJarCheckService((NodeEngineImpl) nodeEngine);
        try {
            JsonArray members = service.collect(futures, 10);
            Assertions.assertTrue(Thread.currentThread().isInterrupted());
            Assertions.assertEquals(3, members.size());
            assertError(members.get(0).asObject(), 5801, "interrupted");
            assertError(members.get(1).asObject(), 5802, "interrupted");
            assertError(members.get(2).asObject(), 5803, "dispatch-failure");
            Assertions.assertTrue(first.isCancelled());
            Assertions.assertTrue(second.isCancelled());
        } finally {
            Thread.interrupted();
        }
    }

    @Test
    void testAMemberReportsTheMissingJarOfARunningJob() throws Exception {
        URL missingJar = new URL("file:///not-there/connector-fake-3.1.0.jar");
        LogicalDag logicalDag =
                TestUtils.createTestLogicalPlan(
                        "batch_fake_to_console.conf", String.valueOf(JOB_ID), JOB_ID);
        JobImmutableInformation job =
                new JobImmutableInformation(
                        JOB_ID,
                        "jar-check",
                        false,
                        nodeEngine.getSerializationService(),
                        logicalDag,
                        Collections.singletonList(missingJar),
                        Collections.emptyList());
        IMap<Long, JobInfo> runningJobs =
                nodeEngine.getHazelcastInstance().getMap(Constant.IMAP_RUNNING_JOB_INFO);
        runningJobs.put(
                JOB_ID,
                new JobInfo(
                        System.currentTimeMillis(),
                        nodeEngine.getSerializationService().toData(job)));
        try {
            JsonArray members =
                    new ConnectorJarCheckService((NodeEngineImpl) nodeEngine).checkConnectorJars();

            Assertions.assertEquals(1, members.size());
            JsonObject member = members.get(0).asObject();
            Assertions.assertNull(member.get(ConnectorJarCheckService.ERROR), member.toString());
            Assertions.assertNotNull(member.get(ConnectorJarCheckService.HOST));
            JsonArray missing = member.get(ConnectorJarCheckService.MISSING_JARS).asArray();
            Assertions.assertEquals(1, missing.size(), member.toString());
            JsonObject entry = missing.get(0).asObject();
            Assertions.assertEquals(String.valueOf(JOB_ID), entry.get("jobId").asString());
            Assertions.assertEquals("jar-check", entry.get("jobName").asString());
            Assertions.assertEquals(missingJar.toString(), entry.get("jar").asString());
        } finally {
            runningJobs.remove(JOB_ID);
        }
    }

    @Test
    void testAMemberThatDoesNotAnswerIsNotReportedAsComplete() throws Exception {
        Map<Address, InternalCompletableFuture<Object>> futures = new LinkedHashMap<>();
        InternalCompletableFuture<Object> answered = new InternalCompletableFuture<>();
        answered.complete("[]");
        InternalCompletableFuture<Object> failed = new InternalCompletableFuture<>();
        failed.completeExceptionally(new IllegalStateException("unknown operation"));
        futures.put(new Address("127.0.0.1", 5801), answered);
        futures.put(new Address("127.0.0.1", 5802), failed);
        futures.put(new Address("127.0.0.1", 5803), new InternalCompletableFuture<>());
        futures.put(new Address("127.0.0.1", 5804), null);

        JsonArray members =
                new ConnectorJarCheckService((NodeEngineImpl) nodeEngine).collect(futures, 1);

        Assertions.assertEquals(4, members.size());
        Assertions.assertEquals(0, members.get(0).asObject().get("missingJars").asArray().size());
        Assertions.assertNull(members.get(0).asObject().get("error"));
        assertError(members.get(1).asObject(), 5802, "execution-failure");
        assertError(members.get(2).asObject(), 5803, "timeout");
        assertError(members.get(3).asObject(), 5804, "dispatch-failure");
    }

    private static void assertError(JsonObject member, int port, String error) {
        Assertions.assertEquals(port, member.get("port").asInt());
        Assertions.assertEquals(error, member.get("error").asString());
        Assertions.assertNull(member.get("missingJars"), member.toString());
    }
}
