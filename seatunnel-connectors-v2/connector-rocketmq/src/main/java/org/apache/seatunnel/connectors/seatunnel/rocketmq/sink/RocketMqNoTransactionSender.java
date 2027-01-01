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

import org.apache.seatunnel.shade.org.apache.commons.lang3.StringUtils;

import org.apache.seatunnel.connectors.seatunnel.rocketmq.common.RocketMqAdminUtil;
import org.apache.seatunnel.connectors.seatunnel.rocketmq.common.RocketMqBaseConfiguration;
import org.apache.seatunnel.connectors.seatunnel.rocketmq.exception.RocketMqConnectorException;

import org.apache.rocketmq.client.exception.MQBrokerException;
import org.apache.rocketmq.client.exception.MQClientException;
import org.apache.rocketmq.client.producer.DefaultMQProducer;
import org.apache.rocketmq.client.producer.SendCallback;
import org.apache.rocketmq.client.producer.SendResult;
import org.apache.rocketmq.client.producer.SendStatus;
import org.apache.rocketmq.client.producer.selector.SelectMessageQueueByHash;
import org.apache.rocketmq.common.message.Message;
import org.apache.rocketmq.remoting.exception.RemotingException;

import lombok.extern.slf4j.Slf4j;

import java.util.concurrent.Semaphore;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicReference;

import static org.apache.seatunnel.connectors.seatunnel.rocketmq.exception.RocketMqConnectorErrorCode.PRODUCER_SEND_MESSAGE_ERROR;
import static org.apache.seatunnel.connectors.seatunnel.rocketmq.exception.RocketMqConnectorErrorCode.PRODUCER_START_ERROR;

@Slf4j
public class RocketMqNoTransactionSender implements RocketMqProducerSender {

    /**
     * The send timeout of the client includes the time a message waits in its queue, so a limit is
     * needed to keep a fast source from running into timeouts.
     */
    static final int MAX_PENDING_SENDS = 1000;

    /** The client checks for timeouts once per second, so an answer can be later than the limit. */
    private static final long ANSWER_MARGIN_MILLIS = 10_000L;

    private final DefaultMQProducer rocketMqProducer;
    private final boolean isSync;
    private final long answerTimeoutMillis;
    private final Semaphore sendPermits = new Semaphore(MAX_PENDING_SENDS);
    private final AtomicReference<Throwable> sendError = new AtomicReference<>();
    private boolean aborted;

    public RocketMqNoTransactionSender(RocketMqBaseConfiguration configuration, boolean isSync) {
        this(RocketMqAdminUtil.initDefaultMqProducer(configuration), isSync, ANSWER_MARGIN_MILLIS);
    }

    RocketMqNoTransactionSender(
            DefaultMQProducer rocketMqProducer, boolean isSync, long answerMarginMillis) {
        this.isSync = isSync;
        this.rocketMqProducer = rocketMqProducer;
        this.answerTimeoutMillis = rocketMqProducer.getSendMsgTimeout() + answerMarginMillis;
        try {
            this.rocketMqProducer.start();
        } catch (MQClientException e) {
            throw new RocketMqConnectorException(PRODUCER_START_ERROR, e);
        }
    }

    @Override
    public void send(Message message) {
        if (message == null) {
            return;
        }
        try {
            if (isSync) {
                if (StringUtils.isEmpty(message.getKeys())) {
                    this.rocketMqProducer.send(message);
                } else {
                    this.rocketMqProducer.send(
                            message, new SelectMessageQueueByHash(), message.getKeys());
                }
            } else {
                sendAsync(message);
            }
        } catch (MQClientException
                | RemotingException
                | InterruptedException
                | MQBrokerException e) {
            throw new RocketMqConnectorException(PRODUCER_SEND_MESSAGE_ERROR, e);
        }
    }

    private void sendAsync(Message message)
            throws MQClientException, RemotingException, InterruptedException {
        checkSendError();
        acquirePermits(1);
        PendingSend callback = new PendingSend();
        boolean accepted = false;
        try {
            // An open send can fail while this one waits for its permit
            checkSendError();
            if (StringUtils.isEmpty(message.getKeys())) {
                this.rocketMqProducer.send(message, callback);
            } else {
                this.rocketMqProducer.send(
                        message, new SelectMessageQueueByHash(), message.getKeys(), callback);
            }
            accepted = true;
        } finally {
            if (!accepted) {
                callback.finish();
            }
        }
    }

    @Override
    public void flush() {
        if (isSync) {
            return;
        }
        acquirePermits(MAX_PENDING_SENDS);
        sendPermits.release(MAX_PENDING_SENDS);
        checkSendError();
    }

    private void acquirePermits(int permits) {
        try {
            if (sendPermits.tryAcquire(permits, answerTimeoutMillis, TimeUnit.MILLISECONDS)) {
                return;
            }
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new RocketMqConnectorException(
                    PRODUCER_SEND_MESSAGE_ERROR, "Interrupted while waiting for RocketMq", e);
        }
        checkSendError();
        throw new RocketMqConnectorException(
                PRODUCER_SEND_MESSAGE_ERROR,
                "RocketMq did not answer all messages within " + answerTimeoutMillis + " ms");
    }

    private void checkSendError() {
        Throwable error = sendError.get();
        if (error != null) {
            throw new RocketMqConnectorException(PRODUCER_SEND_MESSAGE_ERROR, error);
        }
    }

    /**
     * One open send. The client can report the same send twice, when writing to the channel fails
     * and the request times out later, so the permit is released only once.
     */
    private class PendingSend implements SendCallback {
        private final AtomicBoolean finished = new AtomicBoolean();

        @Override
        public void onSuccess(SendResult sendResult) {
            if (sendResult.getSendStatus() == SendStatus.SEND_OK) {
                finish();
            } else {
                // The broker has the message, but did not flush or replicate it as configured
                onException(
                        new MQClientException(
                                "RocketMq answered with status " + sendResult.getSendStatus(),
                                null));
            }
        }

        @Override
        public void onException(Throwable e) {
            log.error("Failed to send data to rocketmq", e);
            sendError.compareAndSet(null, e);
            finish();
        }

        private void finish() {
            if (finished.compareAndSet(false, true)) {
                sendPermits.release();
            }
        }
    }

    @Override
    public void abort() {
        aborted = true;
        this.rocketMqProducer.shutdown();
    }

    @Override
    public void close() throws Exception {
        if (rocketMqProducer != null && !aborted) {
            try {
                flush();
            } finally {
                this.rocketMqProducer.shutdown();
            }
        }
    }
}
