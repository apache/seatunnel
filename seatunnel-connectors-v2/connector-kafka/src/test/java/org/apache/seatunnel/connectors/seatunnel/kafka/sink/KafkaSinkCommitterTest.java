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
import org.apache.seatunnel.connectors.seatunnel.kafka.state.KafkaCommitInfo;

import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.mockito.MockedConstruction;
import org.mockito.Mockito;

import java.util.Collections;
import java.util.Properties;

/** Covers producer ownership and classloader restoration on transaction success and failure. */
class KafkaSinkCommitterTest {
    @ParameterizedTest
    @CsvSource({"false,false", "true,false", "false,true", "true,true"})
    void checkpointCallbacksUseConnectorLoaderAndRestoreCaller(boolean abort, boolean fail) {
        ClassLoader original = Thread.currentThread().getContextClassLoader();
        ClassLoader engine = new ClassLoader(null) {};
        ClassLoader connector = KafkaSinkCommitter.class.getClassLoader();
        IllegalStateException expected = new IllegalStateException("broker rejected transaction");
        KafkaCommitInfo info =
                new KafkaCommitInfo("test-transaction", new Properties(), 1L, (short) 0, true);
        KafkaSinkCommitter committer =
                new KafkaSinkCommitter(ReadonlyConfig.fromMap(Collections.emptyMap()));
        try (MockedConstruction<KafkaInternalProducer> construction =
                Mockito.mockConstruction(
                        KafkaInternalProducer.class,
                        (producer, context) -> {
                            Assertions.assertSame(
                                    connector,
                                    Thread.currentThread().getContextClassLoader(),
                                    "The producer resolves configured serializers during construction");
                            Mockito.doAnswer(
                                            call -> {
                                                Assertions.assertSame(
                                                        connector,
                                                        Thread.currentThread()
                                                                .getContextClassLoader());
                                                if (fail) {
                                                    throw expected;
                                                }
                                                return null;
                                            })
                                    .when(producer)
                                    .commitTransaction();
                            Mockito.doAnswer(
                                            call -> {
                                                Assertions.assertSame(
                                                        connector,
                                                        Thread.currentThread()
                                                                .getContextClassLoader());
                                                if (fail) {
                                                    throw expected;
                                                }
                                                return null;
                                            })
                                    .when(producer)
                                    .abortTransaction();
                        })) {
            Thread.currentThread().setContextClassLoader(engine);
            org.junit.jupiter.api.function.Executable action =
                    () -> {
                        if (abort) {
                            committer.abort(Collections.singletonList(info));
                        } else {
                            committer.commit(Collections.singletonList(info));
                        }
                    };
            if (fail) {
                Assertions.assertSame(
                        expected, Assertions.assertThrows(IllegalStateException.class, action));
            } else {
                Assertions.assertDoesNotThrow(action);
            }
            Mockito.verify(construction.constructed().get(0)).close();
            Assertions.assertSame(engine, Thread.currentThread().getContextClassLoader());
            Assertions.assertEquals(1, construction.constructed().size());
            if (abort) {
                Mockito.verify(construction.constructed().get(0)).abortTransaction();
            } else {
                Mockito.verify(construction.constructed().get(0)).commitTransaction();
            }
        } finally {
            Thread.currentThread().setContextClassLoader(original);
        }
    }

    @ParameterizedTest
    @CsvSource({"false", "true"})
    void failedCallbackClosesProducerAndDoesNotReuseIt(boolean abort) {
        KafkaCommitInfo info = new KafkaCommitInfo("tx", new Properties(), 1L, (short) 0, true);
        KafkaSinkCommitter committer =
                new KafkaSinkCommitter(ReadonlyConfig.fromMap(Collections.emptyMap()));
        IllegalStateException original = new IllegalStateException("operation failed");
        IllegalStateException closeFailure = new IllegalStateException("close failed");
        try (MockedConstruction<KafkaInternalProducer> construction =
                Mockito.mockConstruction(
                        KafkaInternalProducer.class,
                        (producer, context) -> {
                            if (context.getCount() == 1) {
                                if (abort) {
                                    Mockito.doThrow(original).when(producer).abortTransaction();
                                } else {
                                    Mockito.doThrow(original).when(producer).flush();
                                }
                                Mockito.doThrow(closeFailure).when(producer).close();
                            }
                        })) {
            org.junit.jupiter.api.function.Executable action =
                    () -> {
                        if (abort) {
                            committer.abort(Collections.singletonList(info));
                        } else {
                            committer.commit(Collections.singletonList(info));
                        }
                    };
            Assertions.assertSame(
                    original, Assertions.assertThrows(IllegalStateException.class, action));
            Assertions.assertArrayEquals(new Throwable[] {closeFailure}, original.getSuppressed());
            Assertions.assertDoesNotThrow(action);
            Assertions.assertEquals(2, construction.constructed().size());
            construction.constructed().forEach(p -> Mockito.verify(p).close());
            Assertions.assertTrue(info.getKafkaProperties().isEmpty());
        }
    }

    @Test
    void commitInfoDoesNotExposeClientProperties() {
        Properties properties = new Properties();
        properties.put("sasl.jaas.config", "credential-canary");
        properties.put("ssl.keystore.password", "password-canary");
        String diagnostic = new KafkaCommitInfo("tx", properties, 1L, (short) 0, true).toString();
        Assertions.assertFalse(diagnostic.contains("credential-canary"));
        Assertions.assertFalse(diagnostic.contains("password-canary"));
        Assertions.assertFalse(diagnostic.contains("kafkaProperties"));
        Assertions.assertTrue(diagnostic.contains("transactionId=tx"));
    }
}
