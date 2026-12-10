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
import org.apache.seatunnel.api.sink.SinkAggregatedCommitter;
import org.apache.seatunnel.connectors.seatunnel.kafka.KafkaClientUtils;
import org.apache.seatunnel.connectors.seatunnel.kafka.state.KafkaAggregatedCommitInfo;
import org.apache.seatunnel.connectors.seatunnel.kafka.state.KafkaCommitInfo;

import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.common.errors.InvalidPidMappingException;

import lombok.extern.slf4j.Slf4j;

import java.io.IOException;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Properties;
import java.util.stream.Collectors;

/**
 * Commits the Kafka transactions that the writers prepared for a checkpoint.
 *
 * <p>It runs as the aggregated committer, so Zeta stores the commit info of each checkpoint with
 * the checkpoint and passes it to {@link #restoreCommit(List)} when the job is restored from that
 * checkpoint.
 */
@Slf4j
public class KafkaSinkCommitter
        implements SinkAggregatedCommitter<KafkaCommitInfo, KafkaAggregatedCommitInfo> {

    private final ReadonlyConfig pluginConfig;

    private KafkaInternalProducer<?, ?> kafkaProducer;

    public KafkaSinkCommitter(ReadonlyConfig pluginConfig) {
        this.pluginConfig = pluginConfig;
    }

    @Override
    public List<KafkaAggregatedCommitInfo> commit(
            List<KafkaAggregatedCommitInfo> aggregatedCommitInfos) {
        List<KafkaCommitInfo> commitInfos = flatten(aggregatedCommitInfos);
        if (commitInfos.isEmpty()) {
            return Collections.emptyList();
        }
        for (KafkaCommitInfo commitInfo : commitInfos) {
            String transactionId = commitInfo.getTransactionId();
            if (log.isDebugEnabled()) {
                log.debug("Committing transaction {}, commitInfo {}", transactionId, commitInfo);
            }
            KafkaProducer<?, ?> producer = getProducer(commitInfo);
            producer.commitTransaction();
            producer.flush();
        }
        closeProducer();
        return Collections.emptyList();
    }

    /**
     * Commits the transactions of a restored checkpoint again.
     *
     * <p>Committing a transaction that the broker already committed succeeds. An aborted or timed
     * out transaction cannot be committed. Once {@code transactional.id.expiration.ms} has passed,
     * the broker no longer knows the transactional id, so it cannot tell whether the transaction
     * was committed or aborted. In both cases this method throws, so the restore fails instead of
     * moving past rows that may not be visible.
     */
    @Override
    public List<KafkaAggregatedCommitInfo> restoreCommit(
            List<KafkaAggregatedCommitInfo> aggregatedCommitInfos) throws IOException {
        try {
            for (KafkaCommitInfo commitInfo : flatten(aggregatedCommitInfos)) {
                restoreCommit(commitInfo);
            }
            return Collections.emptyList();
        } finally {
            closeProducer();
        }
    }

    private void restoreCommit(KafkaCommitInfo commitInfo) throws IOException {
        String transactionId = commitInfo.getTransactionId();
        try {
            KafkaProducer<?, ?> producer = getProducer(commitInfo);
            producer.commitTransaction();
            producer.flush();
        } catch (InvalidPidMappingException e) {
            throw new IOException(
                    "Kafka transaction "
                            + transactionId
                            + " of the restored checkpoint is no longer known to the broker "
                            + "(transactional.id.expiration.ms passed), so it is unknown whether "
                            + "it was committed or aborted. Start the job without this checkpoint "
                            + "once its rows are checked in Kafka",
                    e);
        } catch (RuntimeException e) {
            throw new IOException(
                    "Kafka transaction "
                            + transactionId
                            + " of the restored checkpoint could not be committed",
                    e);
        }
    }

    @Override
    public KafkaAggregatedCommitInfo combine(List<KafkaCommitInfo> commitInfos) {
        return new KafkaAggregatedCommitInfo(new ArrayList<>(commitInfos));
    }

    @Override
    public void abort(List<KafkaAggregatedCommitInfo> aggregatedCommitInfos) {
        List<KafkaCommitInfo> commitInfos = flatten(aggregatedCommitInfos);
        if (commitInfos.isEmpty()) {
            return;
        }
        for (KafkaCommitInfo commitInfo : commitInfos) {
            KafkaProducer<?, ?> producer = getProducer(commitInfo);
            producer.abortTransaction();
        }
        closeProducer();
    }

    @Override
    public void close() {
        closeProducer();
    }

    /**
     * {@code SinkAggregatedCommitterTask} passes {@code null} to {@link #abort(List)} for a
     * checkpoint without commit info.
     */
    private static List<KafkaCommitInfo> flatten(
            List<KafkaAggregatedCommitInfo> aggregatedCommitInfos) {
        if (aggregatedCommitInfos == null) {
            return Collections.emptyList();
        }
        return aggregatedCommitInfos.stream()
                .flatMap(info -> info.getCommitInfos().stream())
                .collect(Collectors.toList());
    }

    private KafkaInternalProducer<?, ?> getProducer(KafkaCommitInfo commitInfo) {
        if (this.kafkaProducer != null) {
            this.kafkaProducer.setTransactionalId(commitInfo.getTransactionId());
        } else {
            Properties kafkaProperties = commitInfo.getKafkaProperties();
            kafkaProperties.setProperty(
                    ProducerConfig.TRANSACTIONAL_ID_CONFIG, commitInfo.getTransactionId());
            kafkaProducer =
                    new KafkaInternalProducer<>(
                            commitInfo.getKafkaProperties(), commitInfo.getTransactionId());
        }
        kafkaProducer.resumeTransaction(
                commitInfo.getProducerId(), commitInfo.getEpoch(), commitInfo.isTxnStarted());
        return kafkaProducer;
    }

    private void closeProducer() {
        if (this.kafkaProducer != null) {
            KafkaClientUtils.runWithConnectorClassLoader(kafkaProducer::close);
            kafkaProducer = null;
        }
    }
}
