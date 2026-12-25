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
package org.apache.seatunnel.connectors.seatunnel.rocketmq.sink;

import org.apache.seatunnel.api.table.type.BasicType;
import org.apache.seatunnel.api.table.type.SeaTunnelDataType;
import org.apache.seatunnel.api.table.type.SeaTunnelRow;
import org.apache.seatunnel.api.table.type.SeaTunnelRowType;
import org.apache.seatunnel.connectors.seatunnel.rocketmq.common.SchemaFormat;
import org.apache.seatunnel.connectors.seatunnel.rocketmq.exception.RocketMqConnectorException;

import org.apache.rocketmq.client.exception.MQClientException;
import org.apache.rocketmq.client.producer.DefaultMQProducer;
import org.apache.rocketmq.client.producer.MessageQueueSelector;
import org.apache.rocketmq.client.producer.SendCallback;
import org.apache.rocketmq.client.producer.SendResult;
import org.apache.rocketmq.client.producer.SendStatus;
import org.apache.rocketmq.common.message.Message;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.function.Executable;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;
import org.mockito.InOrder;

import java.time.Duration;
import java.util.Queue;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentLinkedQueue;
import java.util.concurrent.TimeUnit;

import static org.junit.jupiter.api.Assertions.assertDoesNotThrow;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTimeoutPreemptively;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.inOrder;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

@Timeout(60)
class RocketMqNoTransactionSenderTest {

    private static final Exception BROKER_BUSY = new MQClientException("broker busy", null);

    private final DefaultMQProducer producer = mock(DefaultMQProducer.class);
    private final Queue<SendCallback> openSends = new ConcurrentLinkedQueue<>();

    @BeforeEach
    void keepCallbacksOpen() throws Exception {
        when(producer.getSendMsgTimeout()).thenReturn(200);
        doAnswer(invocation -> openSends.add(invocation.getArgument(1)))
                .when(producer)
                .send(any(Message.class), any(SendCallback.class));
        doAnswer(invocation -> openSends.add(invocation.getArgument(3)))
                .when(producer)
                .send(
                        any(Message.class),
                        any(MessageQueueSelector.class),
                        any(),
                        any(SendCallback.class));
    }

    @AfterEach
    void clearInterrupt() {
        Thread.interrupted();
    }

    @Test
    void failedSendFailsTheNextSendTheCheckpointAndTheClose() {
        RocketMqNoTransactionSender sender = asyncSender(10_000);
        sender.send(message(null));
        sender.send(message("key"));
        openSends.remove().onSuccess(result(SendStatus.SEND_OK));
        openSends.remove().onException(BROKER_BUSY);

        assertSame(BROKER_BUSY, failure(() -> sender.send(message(null))).getCause());
        assertSame(BROKER_BUSY, failure(sender::flush).getCause());
        assertSame(BROKER_BUSY, failure(sender::close).getCause());
        verify(producer).shutdown();
    }

    @Test
    void checkpointWaitsForOpenSends() throws Exception {
        RocketMqNoTransactionSender sender = asyncSender(30_000);
        sender.send(message(null));
        sender.send(message(null));

        CompletableFuture<Void> checkpoint = CompletableFuture.runAsync(sender::flush);
        openSends.remove().onSuccess(result(SendStatus.SEND_OK));
        Thread.sleep(200);
        assertFalse(checkpoint.isDone());

        openSends.remove().onSuccess(result(SendStatus.SEND_OK));
        checkpoint.get(20, TimeUnit.SECONDS);
        // The sender can be used again after a checkpoint
        sender.send(message(null));
        openSends.remove().onSuccess(result(SendStatus.SEND_OK));
        assertDoesNotThrow(sender::close);
    }

    @Test
    void closeWaitsForOpenSendsBeforeTheShutdown() throws Exception {
        RocketMqNoTransactionSender sender = asyncSender(30_000);
        sender.send(message(null));
        SendCallback callback = mock(SendCallback.class);
        CompletableFuture<Void> answer =
                CompletableFuture.runAsync(
                        () -> {
                            sleep(200);
                            callback.onSuccess(null);
                            openSends.remove().onSuccess(result(SendStatus.SEND_OK));
                        });

        sender.close();

        answer.get(20, TimeUnit.SECONDS);
        InOrder order = inOrder(callback, producer);
        order.verify(callback).onSuccess(null);
        order.verify(producer).shutdown();
    }

    @Test
    void sendWaitsWhenTooManySendsAreOpen() throws Exception {
        RocketMqNoTransactionSender sender = asyncSender(30_000);
        for (int i = 0; i < RocketMqNoTransactionSender.MAX_PENDING_SENDS; i++) {
            sender.send(message(null));
        }

        CompletableFuture<Void> next = CompletableFuture.runAsync(() -> sender.send(message(null)));
        Thread.sleep(200);
        assertFalse(next.isDone());

        openSends.remove().onSuccess(result(SendStatus.SEND_OK));
        next.get(20, TimeUnit.SECONDS);
    }

    @Test
    void waitingSendFailsWhenAnOpenSendFails() throws Exception {
        RocketMqNoTransactionSender sender = asyncSender(30_000);
        for (int i = 0; i < RocketMqNoTransactionSender.MAX_PENDING_SENDS; i++) {
            sender.send(message(null));
        }
        CompletableFuture<RocketMqConnectorException> next =
                CompletableFuture.supplyAsync(() -> failure(() -> sender.send(message(null))));
        Thread.sleep(200);
        assertFalse(next.isDone());

        openSends.remove().onException(BROKER_BUSY);

        assertSame(BROKER_BUSY, next.get(20, TimeUnit.SECONDS).getCause());
        assertEquals(RocketMqNoTransactionSender.MAX_PENDING_SENDS - 1, openSends.size());
    }

    @Test
    void sendReportedTwiceIsCountedOnce() {
        RocketMqNoTransactionSender sender = asyncSender(0);
        sender.send(message(null));
        sender.send(message(null));
        SendCallback first = openSends.remove();
        first.onSuccess(result(SendStatus.SEND_OK));
        first.onSuccess(result(SendStatus.SEND_OK));

        // The second send is still open
        assertTrue(failure(sender::flush).getMessage().contains("within 200 ms"));
    }

    @ParameterizedTest
    @EnumSource(value = SendStatus.class, names = "SEND_OK", mode = EnumSource.Mode.EXCLUDE)
    void answerWithoutSuccessFailsTheCheckpoint(SendStatus status) {
        RocketMqNoTransactionSender sender = asyncSender(10_000);
        sender.send(message(null));
        openSends.remove().onSuccess(result(status));

        assertTrue(failure(sender::flush).getCause().getMessage().contains(status.name()));
    }

    @Test
    void missingAnswerFailsTheCheckpoint() {
        RocketMqNoTransactionSender sender = asyncSender(0);
        sender.send(message(null));

        assertTrue(failure(sender::flush).getMessage().contains("within 200 ms"));
    }

    @Test
    void rejectedSendDoesNotStayOpen() throws Exception {
        MQClientException rejected = new MQClientException("executor rejected", null);
        doThrow(rejected).when(producer).send(any(Message.class), any(SendCallback.class));
        RocketMqNoTransactionSender sender = asyncSender(0);

        assertSame(rejected, failure(() -> sender.send(message(null))).getCause());
        assertDoesNotThrow(sender::flush);
    }

    @Test
    void interruptedCheckpointKeepsTheInterrupt() {
        RocketMqNoTransactionSender sender = asyncSender(30_000);
        sender.send(message(null));
        Thread.currentThread().interrupt();

        assertTrue(failure(sender::flush).getCause() instanceof InterruptedException);
        assertTrue(Thread.currentThread().isInterrupted());
    }

    @Test
    void abortedWriterStopsTheProducerWithoutWaiting() throws Exception {
        RocketMqSinkWriter writer = writer(asyncSender(30_000));
        writer.write(new SeaTunnelRow(new Object[] {"a"}));

        assertTimeoutPreemptively(
                Duration.ofSeconds(20),
                () -> {
                    writer.abortPrepare();
                    // Zeta closes the writer after a failed checkpoint
                    writer.close();
                });

        verify(producer).shutdown();
    }

    @Test
    void writerFailsTheCheckpointWhenASendFailed() {
        RocketMqSinkWriter writer = writer(asyncSender(10_000));
        assertFalse(writer.prepareCommit().isPresent());

        assertDoesNotThrow(() -> writer.write(new SeaTunnelRow(new Object[] {"a"})));
        openSends.remove().onException(BROKER_BUSY);

        assertSame(BROKER_BUSY, failure(writer::prepareCommit).getCause());
    }

    private static RocketMqSinkWriter writer(RocketMqProducerSender sender) {
        ProducerMetadata metadata = new ProducerMetadata();
        metadata.setTopic("topic");
        metadata.setFormat(SchemaFormat.JSON);
        return new RocketMqSinkWriter(
                metadata,
                new SeaTunnelRowType(
                        new String[] {"name"}, new SeaTunnelDataType[] {BasicType.STRING_TYPE}),
                sender);
    }

    private RocketMqNoTransactionSender asyncSender(long answerMarginMillis) {
        return new RocketMqNoTransactionSender(producer, false, answerMarginMillis);
    }

    private static RocketMqConnectorException failure(Executable executable) {
        return assertThrows(RocketMqConnectorException.class, executable);
    }

    private static SendResult result(SendStatus status) {
        SendResult result = new SendResult();
        result.setSendStatus(status);
        return result;
    }

    private static Message message(String key) {
        return new Message("topic", "tag", key, new byte[] {1});
    }

    private static void sleep(long millis) {
        try {
            Thread.sleep(millis);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
    }
}
