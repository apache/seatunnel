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

package org.apache.seatunnel.e2e.connector.v2.qdrant;

import org.apache.seatunnel.e2e.common.TestResource;
import org.apache.seatunnel.e2e.common.TestSuiteBase;
import org.apache.seatunnel.e2e.common.container.EngineType;
import org.apache.seatunnel.e2e.common.container.TestContainer;
import org.apache.seatunnel.e2e.common.junit.DisabledOnContainer;

import org.awaitility.Awaitility;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.TestTemplate;
import org.testcontainers.containers.Container;
import org.testcontainers.lifecycle.Startables;
import org.testcontainers.qdrant.QdrantContainer;
import org.testcontainers.shaded.com.google.common.collect.ImmutableMap;

import io.qdrant.client.QdrantClient;
import io.qdrant.client.QdrantGrpcClient;
import io.qdrant.client.grpc.Collections;
import io.qdrant.client.grpc.JsonWithInt;
import io.qdrant.client.grpc.Points;
import lombok.extern.slf4j.Slf4j;

import java.io.IOException;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.stream.Stream;

import static io.qdrant.client.PointIdFactory.id;
import static io.qdrant.client.ValueFactory.value;
import static io.qdrant.client.VectorFactory.vector;
import static io.qdrant.client.VectorsFactory.namedVectors;

@Slf4j
@DisabledOnContainer(
        value = {},
        type = {EngineType.SPARK, EngineType.FLINK},
        disabledReason = "SPARK and FLINK do not support vector types yet")
public class QdrantIT extends TestSuiteBase implements TestResource {

    private static final String ALIAS = "qdrante2e";
    private static final String AUTH_ALIAS = "qdrantauthe2e";
    private static final String AUTH_API_KEY = "seatunnel-test-key";
    private static final String SOURCE_COLLECTION = "source_collection";
    private static final String SINK_COLLECTION = "sink_collection";
    private static final String NUMERIC_PAYLOAD_COLLECTION = "numeric_payload_collection";
    /**
     * Fixed Qdrant at v1.15.0 for stability; upgrading to v1.17.0+ requires ensuring the SeaTunnel
     * Qdrant connector is compatible with the latest breaking changes.
     */
    private static final String IMAGE = "qdrant/qdrant:v1.15.0";

    private QdrantContainer container;
    private QdrantContainer authenticatedContainer;
    private QdrantClient qdrantClient;
    private QdrantClient authenticatedClient;

    @BeforeAll
    @Override
    public void startUp() throws Exception {
        this.container = new QdrantContainer(IMAGE).withNetwork(NETWORK).withNetworkAliases(ALIAS);
        this.authenticatedContainer =
                new QdrantContainer(IMAGE)
                        .withNetwork(NETWORK)
                        .withNetworkAliases(AUTH_ALIAS)
                        .withEnv("QDRANT__SERVICE__API_KEY", AUTH_API_KEY);
        Startables.deepStart(Stream.of(this.container, this.authenticatedContainer)).join();
        Awaitility.given().ignoreExceptions().await().atMost(10L, TimeUnit.SECONDS);
        this.initQdrant();
        this.initSourceData(qdrantClient);
        this.initSourceData(authenticatedClient);
    }

    private void initQdrant() {
        qdrantClient =
                new QdrantClient(
                        QdrantGrpcClient.newBuilder(
                                        container.getHost(), container.getGrpcPort(), false)
                                .build());
        authenticatedClient =
                new QdrantClient(
                        QdrantGrpcClient.newBuilder(
                                        authenticatedContainer.getHost(),
                                        authenticatedContainer.getGrpcPort(),
                                        false)
                                .withApiKey(AUTH_API_KEY)
                                .build());
    }

    private static <T> T await(Future<T> response) throws InterruptedException, ExecutionException {
        return response.get();
    }

    private void initSourceData(QdrantClient client) throws Exception {
        await(
                client.createCollectionAsync(
                        SOURCE_COLLECTION,
                        ImmutableMap.of(
                                "my_vector",
                                Collections.VectorParams.newBuilder()
                                        .setSize(4)
                                        .setDistance(Collections.Distance.Cosine)
                                        .build())));

        await(
                client.createCollectionAsync(
                        NUMERIC_PAYLOAD_COLLECTION,
                        ImmutableMap.of(
                                "my_vector",
                                Collections.VectorParams.newBuilder()
                                        .setSize(4)
                                        .setDistance(Collections.Distance.Cosine)
                                        .build())));

        await(
                client.createCollectionAsync(
                        SINK_COLLECTION,
                        ImmutableMap.of(
                                "my_vector",
                                Collections.VectorParams.newBuilder()
                                        .setSize(4)
                                        .setDistance(Collections.Distance.Cosine)
                                        .build())));

        List<Points.PointStruct> points = new ArrayList<>();
        for (int i = 1; i <= 10; i++) {
            Points.PointStruct.Builder pointStruct = Points.PointStruct.newBuilder();
            pointStruct.setId(id(i));
            List<Float> floats = Arrays.asList((float) i, (float) i, (float) i, (float) i);
            pointStruct.setVectors(namedVectors(ImmutableMap.of("my_vector", vector(floats))));

            pointStruct.putPayload("file_size", value(i));
            pointStruct.putPayload("file_name", value("file-name-" + i));

            points.add(pointStruct.build());
        }

        await(
                client.upsertAsync(
                        Points.UpsertPoints.newBuilder()
                                .setCollectionName(SOURCE_COLLECTION)
                                .addAllPoints(points)
                                .build()));
    }

    @AfterAll
    @Override
    public void tearDown() {
        this.qdrantClient.close();
        this.authenticatedClient.close();
    }

    @TestTemplate
    public void testQdrant(TestContainer container)
            throws IOException, InterruptedException, ExecutionException {
        Container.ExecResult execResult = container.executeJob("/qdrant-to-qdrant.conf");
        Assertions.assertEquals(0, execResult.getExitCode());
        Assertions.assertEquals(10, await(qdrantClient.countAsync(SINK_COLLECTION)));
    }

    @TestTemplate
    public void testQdrantWithApiKey(TestContainer container)
            throws IOException, InterruptedException, ExecutionException {
        Container.ExecResult execResult = container.executeJob("/qdrant-auth-to-qdrant.conf");
        Assertions.assertEquals(0, execResult.getExitCode());
        Assertions.assertEquals(10, await(authenticatedClient.countAsync(SINK_COLLECTION)));
    }

    /**
     * Numeric payloads must keep the shape their declared SeaTunnel type maps to: BIGINT becomes a
     * Qdrant integer and FLOAT/DOUBLE become Qdrant doubles. Before the fix the sink parsed every
     * numeric payload with the wrong primitive parser, so any fractional double failed the job with
     * a NumberFormatException and a BIGINT above the int range failed as well.
     */
    @TestTemplate
    public void testQdrantNumericPayload(TestContainer container)
            throws IOException, InterruptedException, ExecutionException {
        Container.ExecResult execResult =
                container.executeJob("/fake_to_qdrant_numeric_payload.conf");
        Assertions.assertEquals(0, execResult.getExitCode(), execResult.getStderr());
        Assertions.assertEquals(5, await(qdrantClient.countAsync(NUMERIC_PAYLOAD_COLLECTION)));

        Points.ScrollResponse response =
                await(
                        qdrantClient.scrollAsync(
                                Points.ScrollPoints.newBuilder()
                                        .setCollectionName(NUMERIC_PAYLOAD_COLLECTION)
                                        .setLimit(10)
                                        .build()));
        List<Points.RetrievedPoint> points = response.getResultList();
        Assertions.assertEquals(5, points.size());
        for (Points.RetrievedPoint point : points) {
            Assertions.assertEquals(
                    JsonWithInt.Value.KindCase.INTEGER_VALUE,
                    point.getPayloadOrThrow("id").getKindCase(),
                    "BIGINT payload must be stored as a Qdrant integer");
            Assertions.assertEquals(
                    JsonWithInt.Value.KindCase.DOUBLE_VALUE,
                    point.getPayloadOrThrow("score").getKindCase(),
                    "DOUBLE payload must be stored as a Qdrant double");
            Assertions.assertEquals(
                    JsonWithInt.Value.KindCase.DOUBLE_VALUE,
                    point.getPayloadOrThrow("ratio").getKindCase(),
                    "FLOAT payload must be stored as a Qdrant double");
        }
    }
}
