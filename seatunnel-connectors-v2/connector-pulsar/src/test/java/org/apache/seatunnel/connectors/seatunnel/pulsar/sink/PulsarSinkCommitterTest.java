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

import org.apache.seatunnel.connectors.seatunnel.pulsar.state.PulsarCommitInfo;

import org.apache.pulsar.client.api.transaction.TransactionCoordinatorClient;
import org.apache.pulsar.client.api.transaction.TransactionCoordinatorClientException;
import org.apache.pulsar.client.api.transaction.TransactionCoordinatorClientException.InvalidTxnStatusException;
import org.apache.pulsar.client.api.transaction.TransactionCoordinatorClientException.TransactionNotFoundException;
import org.apache.pulsar.client.api.transaction.TxnID;

import org.junit.jupiter.api.Test;

import java.lang.reflect.Proxy;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;

public class PulsarSinkCommitterTest {

    private static final TxnID ENDED = new TxnID(0L, 1L);
    private static final TxnID OPEN = new TxnID(0L, 2L);

    /**
     * A restore commits the transaction of its checkpoint again. The broker no longer knows a
     * transaction that has ended, and that answer must not keep the other transactions of the same
     * call from being committed.
     */
    @Test
    public void testCommitSkipsTransactionTheBrokerNoLongerKnows() throws Exception {
        List<TxnID> committed = new ArrayList<>();
        PulsarSinkCommitter committer =
                new PulsarSinkCommitter(
                        coordinatorClient(
                                txnID -> {
                                    if (ENDED.equals(txnID)) {
                                        throw new TransactionNotFoundException(
                                                "The transaction with this txdID `(0,1)`not found");
                                    }
                                    committed.add(txnID);
                                }));

        committer.commit(Arrays.asList(new PulsarCommitInfo(ENDED), new PulsarCommitInfo(OPEN)));

        assertEquals(Collections.singletonList(OPEN), committed);
    }

    /** Any other answer of the broker still fails the commit. */
    @Test
    public void testCommitFailsWhenTransactionCannotBeCommitted() {
        PulsarSinkCommitter committer =
                new PulsarSinkCommitter(
                        coordinatorClient(
                                txnID -> {
                                    throw new InvalidTxnStatusException(
                                            "Expect Txn `(0,2)` to be in OPEN status");
                                }));

        assertThrows(
                InvalidTxnStatusException.class,
                () -> committer.commit(Collections.singletonList(new PulsarCommitInfo(OPEN))));
    }

    private interface CommitAnswer {
        void commit(TxnID txnID) throws TransactionCoordinatorClientException;
    }

    private static TransactionCoordinatorClient coordinatorClient(CommitAnswer answer) {
        return (TransactionCoordinatorClient)
                Proxy.newProxyInstance(
                        TransactionCoordinatorClient.class.getClassLoader(),
                        new Class[] {TransactionCoordinatorClient.class},
                        (proxy, method, args) -> {
                            if ("commit".equals(method.getName())) {
                                answer.commit((TxnID) args[0]);
                                return null;
                            }
                            throw new UnsupportedOperationException(method.getName());
                        });
    }
}
