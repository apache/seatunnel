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

package org.apache.seatunnel.connectors.seatunnel.pulsar.source.enumerator;

import org.apache.seatunnel.api.common.metrics.MetricsContext;
import org.apache.seatunnel.api.event.EventListener;
import org.apache.seatunnel.api.source.Boundedness;
import org.apache.seatunnel.api.source.SourceEvent;
import org.apache.seatunnel.api.source.SourceSplitEnumerator;
import org.apache.seatunnel.api.table.catalog.TablePath;
import org.apache.seatunnel.connectors.seatunnel.pulsar.source.PulsarConsumerMetadata;
import org.apache.seatunnel.connectors.seatunnel.pulsar.source.enumerator.cursor.stop.NeverStopCursor;
import org.apache.seatunnel.connectors.seatunnel.pulsar.source.enumerator.discoverer.PulsarDiscoverer;
import org.apache.seatunnel.connectors.seatunnel.pulsar.source.enumerator.topic.TopicPartition;
import org.apache.seatunnel.connectors.seatunnel.pulsar.source.split.PulsarPartitionSplit;

import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.stream.Collectors;
import java.util.stream.IntStream;

class PulsarSplitEnumeratorTest {

    @Test
    void shouldAssignNonPartitionedTopicToOneReader() throws Exception {
        for (String topic : new String[] {"my-topic", "persistent://public/default/events"}) {
            for (int parallelism = 1; parallelism <= 4; parallelism++) {
                TestingContext context = new TestingContext(parallelism);
                runEnumerator(context, PulsarDiscoverer.toTopicPartitions(topic, 0));

                Assertions.assertEquals(
                        1, context.assigned.size(), topic + " with parallelism " + parallelism);
                Assertions.assertEquals(parallelism, context.noMoreSplits.size());
            }
        }
    }

    @Test
    void shouldKeepOwnerOfSplitsThatAlreadyHadAReader() {
        for (int i = 0; i < 100; i++) {
            String topic = "topic-" + i;
            for (int numReaders = 1; numReaders <= 8; numReaders++) {
                int startIndex = ((topic.hashCode() * 31) & Integer.MAX_VALUE) % numReaders;
                for (int partition = -1; partition < 10; partition++) {
                    int owner =
                            PulsarSplitEnumerator.getSplitOwner(
                                    new TopicPartition(topic, partition), numReaders);
                    int formerOwner = (startIndex + partition) % numReaders;
                    // Only the former owner -1, which is not a reader, may change
                    Assertions.assertEquals(formerOwner < 0 ? numReaders - 1 : formerOwner, owner);
                }
            }
        }
    }

    private static void runEnumerator(TestingContext context, List<TopicPartition> partitions)
            throws Exception {
        PulsarConsumerMetadata metadata =
                new PulsarConsumerMetadata(
                        null, null, null, null, null, NeverStopCursor.INSTANCE, null);
        new PulsarSplitEnumerator(
                        context,
                        null,
                        admin -> new HashSet<>(partitions),
                        -1,
                        Collections.singletonMap(TablePath.of("db.table"), metadata),
                        Boundedness.BOUNDED)
                .run();
    }

    private static class TestingContext
            implements SourceSplitEnumerator.Context<PulsarPartitionSplit> {
        private final int parallelism;
        private final Map<TopicPartition, Integer> assigned = new HashMap<>();
        private final Set<Integer> noMoreSplits = new HashSet<>();

        private TestingContext(int parallelism) {
            this.parallelism = parallelism;
        }

        @Override
        public int currentParallelism() {
            return parallelism;
        }

        @Override
        public Set<Integer> registeredReaders() {
            return IntStream.range(0, parallelism).boxed().collect(Collectors.toSet());
        }

        @Override
        public void assignSplit(int subtaskId, List<PulsarPartitionSplit> splits) {
            splits.forEach(split -> assigned.put(split.getPartition(), subtaskId));
        }

        @Override
        public void signalNoMoreSplits(int subtask) {
            noMoreSplits.add(subtask);
        }

        @Override
        public void sendEventToSourceReader(int subtaskId, SourceEvent event) {}

        @Override
        public MetricsContext getMetricsContext() {
            return null;
        }

        @Override
        public EventListener getEventListener() {
            return null;
        }
    }
}
