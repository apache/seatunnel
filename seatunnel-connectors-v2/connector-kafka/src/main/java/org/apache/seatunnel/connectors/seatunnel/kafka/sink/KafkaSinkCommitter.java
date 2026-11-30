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

package org.apache.seatunnel.connectors.seatunnel.kafka.sink;

import org.apache.seatunnel.api.configuration.ReadonlyConfig;
import org.apache.seatunnel.api.sink.SinkCommitter;
import org.apache.seatunnel.connectors.seatunnel.kafka.KafkaClientUtils;
import org.apache.seatunnel.connectors.seatunnel.kafka.state.KafkaCommitInfo;

import org.apache.kafka.clients.producer.ProducerConfig;

import lombok.extern.slf4j.Slf4j;

import java.util.List;
import java.util.Properties;

@Slf4j
public class KafkaSinkCommitter implements SinkCommitter<KafkaCommitInfo> {

    public KafkaSinkCommitter(ReadonlyConfig pluginConfig) {}

    /**
     * Commits the batch under the connector classloader and releases its producer on every outcome.
     */
    @Override
    public List<KafkaCommitInfo> commit(List<KafkaCommitInfo> commitInfos) {
        completeTransactions(commitInfos, false);
        return commitInfos;
    }

    /** Aborts the batch with the same resource and classloader ownership as a successful commit. */
    @Override
    public void abort(List<KafkaCommitInfo> commitInfos) {
        completeTransactions(commitInfos, true);
    }

    private void completeTransactions(List<KafkaCommitInfo> commitInfos, boolean abort) {
        if (commitInfos.isEmpty()) {
            return;
        }
        KafkaClientUtils.runWithConnectorClassLoader(
                () -> {
                    KafkaCommitInfo first = commitInfos.get(0);
                    Properties properties = new Properties();
                    properties.putAll(first.getKafkaProperties());
                    properties.setProperty(
                            ProducerConfig.TRANSACTIONAL_ID_CONFIG, first.getTransactionId());
                    // A producer belongs to this callback, including failures during resume/flush.
                    // Try-with-resources preserves the transaction failure if close also fails.
                    try (KafkaInternalProducer<?, ?> producer =
                            new KafkaInternalProducer<>(properties, first.getTransactionId())) {
                        for (KafkaCommitInfo info : commitInfos) {
                            producer.setTransactionalId(info.getTransactionId());
                            producer.resumeTransaction(
                                    info.getProducerId(), info.getEpoch(), info.isTxnStarted());
                            log.debug(
                                    "Completing Kafka transaction {}, producer {}, epoch {}, abort {}",
                                    info.getTransactionId(),
                                    info.getProducerId(),
                                    info.getEpoch(),
                                    abort);
                            if (abort) {
                                producer.abortTransaction();
                            } else {
                                producer.commitTransaction();
                                producer.flush();
                            }
                        }
                    }
                });
    }
}
