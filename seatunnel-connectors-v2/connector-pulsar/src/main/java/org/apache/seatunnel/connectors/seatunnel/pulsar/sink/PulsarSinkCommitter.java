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

package org.apache.seatunnel.connectors.seatunnel.pulsar.sink;

import org.apache.seatunnel.api.sink.SinkCommitter;
import org.apache.seatunnel.connectors.seatunnel.pulsar.config.PulsarClientConfig;
import org.apache.seatunnel.connectors.seatunnel.pulsar.config.PulsarConfigUtil;
import org.apache.seatunnel.connectors.seatunnel.pulsar.config.PulsarSemantics;
import org.apache.seatunnel.connectors.seatunnel.pulsar.state.PulsarCommitInfo;

import org.apache.pulsar.client.api.PulsarClient;
import org.apache.pulsar.client.api.PulsarClientException;
import org.apache.pulsar.client.api.transaction.TransactionCoordinatorClient;
import org.apache.pulsar.client.api.transaction.TransactionCoordinatorClientException.TransactionNotFoundException;
import org.apache.pulsar.client.api.transaction.TxnID;

import lombok.extern.slf4j.Slf4j;

import java.io.IOException;
import java.util.List;

@Slf4j
public class PulsarSinkCommitter implements SinkCommitter<PulsarCommitInfo> {

    private PulsarClientConfig clientConfig;
    private PulsarClient pulsarClient;
    private TransactionCoordinatorClient coordinatorClient;

    public PulsarSinkCommitter(PulsarClientConfig clientConfig) {
        this.clientConfig = clientConfig;
    }

    PulsarSinkCommitter(TransactionCoordinatorClient coordinatorClient) {
        this.coordinatorClient = coordinatorClient;
    }

    /**
     * Commits the transaction of every commit info.
     *
     * <p>A restore commits the transaction of its checkpoint again, and that transaction has
     * usually been committed already. The broker forgets a transaction as soon as it ends, so it
     * answers that the transaction is not found, and it gives the same answer for a transaction it
     * aborted at the transaction timeout. The two cases cannot be told apart, so such a transaction
     * is skipped with a warning instead of failing every restore.
     *
     * @param commitInfos the transactions to commit
     * @return the given commit infos
     * @throws IOException if a transaction cannot be committed for another reason
     */
    @Override
    public List<PulsarCommitInfo> commit(List<PulsarCommitInfo> commitInfos) throws IOException {
        if (commitInfos.isEmpty()) {
            return commitInfos;
        }

        TransactionCoordinatorClient client = transactionCoordinatorClient();

        for (PulsarCommitInfo pulsarCommitInfo : commitInfos) {
            TxnID txnID = pulsarCommitInfo.getTxnID();
            try {
                client.commit(txnID);
            } catch (TransactionNotFoundException e) {
                log.warn(
                        "Pulsar transaction {} is no longer known to the broker, skip committing"
                                + " it. It was either committed before, which is expected when a"
                                + " restore commits its checkpoint again, or aborted at the"
                                + " transaction timeout before it was committed, in which case the"
                                + " rows written in it are lost.",
                        txnID);
            }
        }
        return commitInfos;
    }

    @Override
    public void abort(List<PulsarCommitInfo> commitInfos) throws IOException {
        if (commitInfos.isEmpty()) {
            return;
        }
        TransactionCoordinatorClient client = transactionCoordinatorClient();
        for (PulsarCommitInfo commitInfo : commitInfos) {
            TxnID txnID = commitInfo.getTxnID();
            client.abort(txnID);
        }
        if (this.pulsarClient != null) {
            try {
                PulsarConfigUtil.runWithConnectorClassLoader(pulsarClient::close);
            } catch (Exception e) {
                throw new IOException(
                        "Failed to close Pulsar client after aborting transactions.", e);
            }
        }
    }

    private TransactionCoordinatorClient transactionCoordinatorClient()
            throws PulsarClientException {
        if (coordinatorClient == null) {
            this.pulsarClient =
                    PulsarConfigUtil.createClient(clientConfig, PulsarSemantics.EXACTLY_ONCE);
            this.coordinatorClient = PulsarConfigUtil.getTcClient(pulsarClient);
        }
        return coordinatorClient;
    }
}
