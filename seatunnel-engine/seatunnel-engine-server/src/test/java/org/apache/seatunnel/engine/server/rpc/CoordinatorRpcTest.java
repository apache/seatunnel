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

package org.apache.seatunnel.engine.server.rpc;

import org.apache.seatunnel.engine.cluster.exception.ClusterException;
import org.apache.seatunnel.engine.core.job.ConnectorJar;
import org.apache.seatunnel.engine.core.job.ConnectorJarIdentifier;
import org.apache.seatunnel.engine.core.job.ConnectorJarType;
import org.apache.seatunnel.engine.core.protocol.CoordinatorClientProtocol;

import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

import java.io.ByteArrayOutputStream;
import java.io.DataOutputStream;
import java.io.IOException;
import java.nio.charset.StandardCharsets;

class CoordinatorRpcTest {

    @Test
    void jobStatusPayloadRoundTrips() {
        byte[] request = CoordinatorRpc.encodeJobStatusRequest(Long.MAX_VALUE);
        Assertions.assertEquals(Long.MAX_VALUE, CoordinatorRpc.decodeJobStatusRequest(request));

        byte[] response = CoordinatorRpc.encodeJobStatusResponse(7);
        Assertions.assertEquals(7, CoordinatorRpc.decodeJobStatusResponse(response));
    }

    @Test
    void nodeHttpPortPayloadRoundTrips() {
        CoordinatorRpc.decodeNodeHttpPortRequest(CoordinatorRpc.encodeNodeHttpPortRequest());

        byte[] response = CoordinatorRpc.encodeNodeHttpPortResponse(18085);
        Assertions.assertEquals(18085, CoordinatorRpc.decodeNodeHttpPortResponse(response));
    }

    @Test
    void textPayloadRoundTrips() {
        String text = "作业状态 unknown 中文 \"quoted\"";

        Assertions.assertEquals(
                text, CoordinatorRpc.decodeTextResponse(CoordinatorRpc.encodeTextResponse(text)));
        Assertions.assertEquals(
                text,
                CoordinatorRpc.decodeMessageRequest(CoordinatorRpc.encodeMessageRequest(text)));
    }

    @Test
    void nullTextPayloadRoundTrips() {
        Assertions.assertNull(
                CoordinatorRpc.decodeTextResponse(CoordinatorRpc.encodeTextResponse(null)));
        Assertions.assertNull(
                CoordinatorRpc.decodeMessageRequest(CoordinatorRpc.encodeMessageRequest(null)));
    }

    @Test
    void connectorJarUploadPayloadRoundTrips() {
        byte[] jarId = {1, 2, 3};
        byte[] jarData = "connector-jar-bytes".getBytes(StandardCharsets.UTF_8);
        ConnectorJar jar =
                ConnectorJar.createConnectorJar(
                        jarId, ConnectorJarType.COMMON_PLUGIN_JAR, jarData, "demo.jar");

        CoordinatorClientProtocol.UploadConnectorJarRequest request =
                CoordinatorClientProtocol.decodeUploadConnectorJarRequest(
                        CoordinatorClientProtocol.encodeUploadConnectorJarRequest(42L, jar));
        Assertions.assertEquals(42L, request.getJobId());
        Assertions.assertArrayEquals(jarId, request.getConnectorJar().getConnectorJarID());
        Assertions.assertEquals(
                ConnectorJarType.COMMON_PLUGIN_JAR, request.getConnectorJar().getType());
        Assertions.assertArrayEquals(jarData, request.getConnectorJar().getData());
        Assertions.assertEquals("demo.jar", request.getConnectorJar().getFileName());

        ConnectorJarIdentifier identifier =
                ConnectorJarIdentifier.of(
                        jarId,
                        ConnectorJarType.CONNECTOR_PLUGIN_JAR,
                        "demo.jar",
                        "/tmp/connectors/demo.jar");
        Assertions.assertEquals(
                identifier,
                CoordinatorClientProtocol.decodeUploadConnectorJarResponse(
                        CoordinatorClientProtocol.encodeUploadConnectorJarResponse(identifier)));
    }

    @Test
    void textWhoseLengthExceedsTheFrameIsRejected() throws IOException {
        ByteArrayOutputStream buffer = new ByteArrayOutputStream();
        try (DataOutputStream out = new DataOutputStream(buffer)) {
            out.writeInt(0x53544331);
            out.writeByte(1);
            out.writeInt(1024);
            out.write(new byte[] {1, 2, 3});
        }

        Assertions.assertThrows(
                ClusterException.class,
                () -> CoordinatorRpc.decodeTextResponse(buffer.toByteArray()));
    }

    @Test
    void frameWithAnotherMagicIsRejected() throws IOException {
        byte[] payload = frame(0x12345678, 1);

        ClusterException failure =
                Assertions.assertThrows(
                        ClusterException.class,
                        () -> CoordinatorRpc.decodeJobStatusRequest(payload));

        Assertions.assertTrue(failure.getMessage().contains("magic"));
    }

    @Test
    void frameWithAnotherVersionIsRejected() throws IOException {
        byte[] payload = frame(0x53544331, 2);

        ClusterException failure =
                Assertions.assertThrows(
                        ClusterException.class,
                        () -> CoordinatorRpc.decodeJobStatusRequest(payload));

        Assertions.assertTrue(failure.getMessage().contains("version"));
    }

    @Test
    void truncatedFrameIsRejected() {
        Assertions.assertThrows(
                ClusterException.class,
                () -> CoordinatorRpc.decodeJobStatusRequest(new byte[] {0x53, 0x54}));
    }

    @Test
    void nullFrameIsRejected() {
        Assertions.assertThrows(
                ClusterException.class, () -> CoordinatorRpc.decodeNodeHttpPortRequest(null));
    }

    @Test
    void onlyCoordinatorMethodsRequireTheCoordinator() {
        Assertions.assertTrue(CoordinatorRpc.requiresCoordinator(CoordinatorRpc.JOB_STATUS));
        // Every node binds its own REST listener, so the port lookup must answer locally instead
        // of being redirected to the leader.
        Assertions.assertFalse(CoordinatorRpc.requiresCoordinator(CoordinatorRpc.NODE_HTTP_PORT));
        Assertions.assertTrue(CoordinatorRpc.requiresCoordinator(CoordinatorRpc.JOB_DETAIL_STATUS));
        Assertions.assertTrue(CoordinatorRpc.requiresCoordinator(CoordinatorRpc.JOB_HISTORY));
        Assertions.assertTrue(CoordinatorRpc.requiresCoordinator(CoordinatorRpc.HEALTH_METRICS));
        Assertions.assertTrue(CoordinatorRpc.requiresCoordinator(CoordinatorRpc.PRINT_MESSAGE));
        Assertions.assertTrue(CoordinatorRpc.requiresCoordinator(CoordinatorRpc.JOB_TASK_MAPPING));
        Assertions.assertTrue(CoordinatorRpc.requiresCoordinator(CoordinatorRpc.JOB_DIAGNOSTICS));
        Assertions.assertTrue(CoordinatorRpc.requiresCoordinator(CoordinatorRpc.JOB_METRICS));
        Assertions.assertTrue(
                CoordinatorRpc.requiresCoordinator(CoordinatorRpc.RUNNING_JOB_METRICS));
        Assertions.assertTrue(CoordinatorRpc.requiresCoordinator(CoordinatorRpc.REPORT_JOB_EVENTS));
        Assertions.assertTrue(CoordinatorRpc.requiresCoordinator(CoordinatorRpc.REPORT_METRICS));
        Assertions.assertFalse(
                CoordinatorRpc.requiresCoordinator(
                        new org.apache.seatunnel.engine.cluster.rpc.RpcMethod("Task", "deploy")));
    }

    private static byte[] frame(int magic, int version) throws IOException {
        ByteArrayOutputStream buffer = new ByteArrayOutputStream();
        try (DataOutputStream out = new DataOutputStream(buffer)) {
            out.writeInt(magic);
            out.writeByte(version);
            out.writeLong(1L);
        }
        return buffer.toByteArray();
    }
}
