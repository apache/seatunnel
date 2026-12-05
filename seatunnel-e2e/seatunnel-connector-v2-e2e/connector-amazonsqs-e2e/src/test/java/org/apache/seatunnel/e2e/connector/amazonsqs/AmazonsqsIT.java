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

package org.apache.seatunnel.e2e.connector.amazonsqs;

import org.apache.seatunnel.common.utils.JsonUtils;
import org.apache.seatunnel.e2e.common.TestResource;
import org.apache.seatunnel.e2e.common.TestSuiteBase;
import org.apache.seatunnel.e2e.common.container.TestContainer;

import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.TestTemplate;
import org.testcontainers.containers.Container;
import org.testcontainers.containers.localstack.LocalStackContainer;
import org.testcontainers.containers.output.Slf4jLogConsumer;
import org.testcontainers.images.builder.Transferable;
import org.testcontainers.lifecycle.Startables;
import org.testcontainers.utility.DockerLoggerFactory;

import com.github.dockerjava.api.command.InspectContainerResponse;
import lombok.extern.slf4j.Slf4j;
import software.amazon.awssdk.auth.credentials.AwsBasicCredentials;
import software.amazon.awssdk.auth.credentials.StaticCredentialsProvider;
import software.amazon.awssdk.regions.Region;
import software.amazon.awssdk.services.sqs.SqsClient;
import software.amazon.awssdk.services.sqs.model.Message;

import java.math.BigDecimal;
import java.util.Arrays;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.TimeUnit;
import java.util.stream.Stream;

import static org.awaitility.Awaitility.await;
import static org.awaitility.Awaitility.given;

@Slf4j
public class AmazonsqsIT extends TestSuiteBase implements TestResource {

    private static final String LOCALSTACK_DOCKER_IMAGE_VERSION = "3.7";
    private static final String LOCALSTACK_DOCKER_IMAGE =
            "localstack/localstack:" + LOCALSTACK_DOCKER_IMAGE_VERSION;
    private static final String AMAZONSQS_JOB_CONFIG = "/amazonsqsIT_source_to_sink.conf";
    private static final String AMAZONSQS_CONTAINER_HOST = "sqs-host";
    private static final int AMAZONSQS_CONTAINER_PORT = 4566;
    private static final String SINK_QUEUE = "sink_queue";
    private static final String SOURCE_QUEUE = "source_queue";
    private static final String LOCALSTACK_STARTER_READY = "/testcontainers_start.ready";

    private static final String TEST_MESSAGE = "{\"name\":\"test_name\"}";

    protected SqsClient sqsClient;

    private LocalStackContainer localstack;

    @BeforeAll
    @Override
    public void startUp() throws Exception {
        // start a localstack docker container
        localstack =
                new LocalStackContainer(LOCALSTACK_DOCKER_IMAGE_VERSION) {
                    @Override
                    protected void containerIsStarting(InspectContainerResponse containerInfo) {
                        super.containerIsStarting(containerInfo);
                        // Script existence alone does not mean Docker has finished copying it.
                        copyFileToContainer(Transferable.of(new byte[0]), LOCALSTACK_STARTER_READY);
                    }
                }.withCreateContainerCmdModifier(
                                cmd ->
                                        cmd.withEntrypoint(
                                                "sh",
                                                "-c",
                                                "while [ ! -f "
                                                        + LOCALSTACK_STARTER_READY
                                                        + " ]; do sleep 0.1; done; exec /testcontainers_start.sh"))
                        .withServices(LocalStackContainer.Service.SQS)
                        .withEnv("AWS_DEFAULT_REGION", "us-east-1")
                        .withEnv("AWS_ACCESS_KEY_ID", "1234")
                        .withEnv("AWS_SECRET_ACCESS_KEY", "abcd")
                        .withNetwork(NETWORK)
                        .withNetworkAliases(AMAZONSQS_CONTAINER_HOST)
                        .withExposedPorts(AMAZONSQS_CONTAINER_PORT)
                        .withLogConsumer(
                                new Slf4jLogConsumer(
                                        DockerLoggerFactory.getLogger(LOCALSTACK_DOCKER_IMAGE)));

        Startables.deepStart(Stream.of(localstack)).join();

        log.info("localstack container started");
        given().ignoreExceptions()
                .await()
                .atLeast(100, TimeUnit.MILLISECONDS)
                .pollInterval(500, TimeUnit.MILLISECONDS)
                .atMost(120, TimeUnit.SECONDS)
                .untilAsserted(this::initializeSqsClient);
    }

    private void initializeSqsClient() {
        // create a sqs client
        sqsClient =
                SqsClient.builder()
                        .endpointOverride(
                                localstack.getEndpointOverride(LocalStackContainer.Service.SQS))
                        .region(Region.US_EAST_1)
                        .credentialsProvider(
                                StaticCredentialsProvider.create(
                                        AwsBasicCredentials.create("1234", "abcd")))
                        .build();

        // create source and sink queue
        sqsClient.createQueue(r -> r.queueName(SOURCE_QUEUE));
        sqsClient.createQueue(r -> r.queueName(SINK_QUEUE));
        // wait for create complete
        await().atMost(10, TimeUnit.SECONDS)
                .pollInterval(1, TimeUnit.SECONDS)
                .ignoreExceptionsInstanceOf(Exception.class)
                .untilAsserted(
                        () -> {
                            getQueueUrl(SOURCE_QUEUE);
                            getQueueUrl(SINK_QUEUE);
                        });

        // insert message to source queue
        String sourceQueueUrl = getQueueUrl(SOURCE_QUEUE);
        sqsClient.sendMessage(r -> r.queueUrl(sourceQueueUrl).messageBody(TEST_MESSAGE));
    }

    private String getQueueUrl(String queueName) {
        return sqsClient.getQueueUrl(r -> r.queueName(queueName)).queueUrl();
    }

    @AfterAll
    @Override
    public void tearDown() throws Exception {
        if (localstack != null) {
            localstack.close();
        }
    }

    @TestTemplate
    public void testAmazonSqs(TestContainer container) throws Exception {
        Container.ExecResult execResult = container.executeJob(AMAZONSQS_JOB_CONFIG);
        Assertions.assertEquals(0, execResult.getExitCode());
        assertHasDataAndCompareResult();
    }

    @TestTemplate
    public void testDebeziumDecimalModes(TestContainer container) throws Exception {
        assertDebeziumDecimalMode(container, "string", new BigDecimal("1234"));
        assertDebeziumDecimalMode(container, "precise", new BigDecimal("-26588.24"));
    }

    private void assertDebeziumDecimalMode(
            TestContainer container, String mode, BigDecimal expected) throws Exception {
        String suffix = UUID.randomUUID().toString();
        String sourceQueue = "decimal_source_" + suffix;
        String sinkQueue = "decimal_sink_" + suffix;
        String inputUrl = sqsClient.createQueue(r -> r.queueName(sourceQueue)).queueUrl();
        String outputUrl = sqsClient.createQueue(r -> r.queueName(sinkQueue)).queueUrl();
        String body = "{\"op\":\"c\",\"before\":null,\"after\":{\"amount\":\"1234\"}}";
        sqsClient.sendMessage(r -> r.queueUrl(inputUrl).messageBody(body));

        Container.ExecResult result =
                container.executeJob(
                        "/amazonsqs_debezium_decimal.conf",
                        Arrays.asList(
                                "source_queue=" + sourceQueue,
                                "sink_queue=" + sinkQueue,
                                "mode=" + mode));
        Assertions.assertEquals(0, result.getExitCode(), result.getStderr());
        List<Message> messages =
                sqsClient.receiveMessage(r -> r.queueUrl(outputUrl).waitTimeSeconds(5)).messages();
        Assertions.assertEquals(1, messages.size());
        BigDecimal amount =
                JsonUtils.parseObject(messages.get(0).body()).get("amount").decimalValue();
        Assertions.assertEquals(0, expected.compareTo(amount));
    }

    private void assertHasDataAndCompareResult() {
        // check if there is message in sink queue, and compare the sink record with the source
        // record
        // the message is invisible after reception, so don't call it twice.
        String sinkQueueUrl = getQueueUrl(SINK_QUEUE);
        List<Message> messages = sqsClient.receiveMessage(r -> r.queueUrl(sinkQueueUrl)).messages();
        Assertions.assertEquals(1, messages.size());
        Assertions.assertEquals(TEST_MESSAGE, messages.get(0).body());
    }
}
