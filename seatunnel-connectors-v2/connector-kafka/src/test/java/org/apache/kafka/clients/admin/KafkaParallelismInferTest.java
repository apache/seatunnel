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

package org.apache.kafka.clients.admin;

import org.apache.seatunnel.api.configuration.ReadonlyConfig;
import org.apache.seatunnel.connectors.seatunnel.kafka.source.KafkaSource;

import org.apache.kafka.common.KafkaFuture;
import org.apache.kafka.common.Node;
import org.apache.kafka.common.TopicPartitionInfo;
import org.apache.kafka.common.internals.KafkaFutureImpl;

import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;
import org.mockito.Mockito;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collection;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CancellationException;
import java.util.concurrent.TimeUnit;

class KafkaParallelismInferTest {

    @Test
    void testInferParallelismForSingleAndMultipleTopicsWithWhitespace() {
        AdminClient adminClient = Mockito.mock(AdminClient.class);
        Map<String, List<TopicPartitionInfo>> topicPartitions = new HashMap<>();
        topicPartitions.put("topic_a", createPartitions(3, 0));
        topicPartitions.put("topic_b", createPartitions(4, 0));
        stubDescribeTopics(adminClient, topicPartitions);

        KafkaSource singleTopic = new KafkaSource(baseConfig("topic_a"));
        Assertions.assertEquals(3, singleTopic.inferParallelism(adminClient));

        KafkaSource multiTopicWithSpaces = new KafkaSource(baseConfig("topic_a, topic_b , "));
        Assertions.assertEquals(7, multiTopicWithSpaces.inferParallelism(adminClient));
    }

    @Test
    void testInferParallelismForPatternTopic() {
        AdminClient adminClient = Mockito.mock(AdminClient.class);
        ListTopicsResult listTopicsResult = Mockito.mock(ListTopicsResult.class);
        Mockito.when(listTopicsResult.names())
                .thenReturn(
                        KafkaFuture.completedFuture(
                                new HashSet<>(
                                        Arrays.asList("orders_us", "orders_eu", "payments_us"))));
        Mockito.when(adminClient.listTopics()).thenReturn(listTopicsResult);

        Map<String, List<TopicPartitionInfo>> topicPartitions = new HashMap<>();
        topicPartitions.put("orders_us", createPartitions(2, 0));
        topicPartitions.put("orders_eu", createPartitions(5, 0));
        topicPartitions.put("payments_us", createPartitions(10, 0));
        stubDescribeTopics(adminClient, topicPartitions);

        Map<String, Object> configMap = new HashMap<>();
        configMap.put("bootstrap.servers", "localhost:9092");
        configMap.put("topic", "orders_.*");
        configMap.put("pattern", true);

        KafkaSource patternSource = new KafkaSource(ReadonlyConfig.fromMap(configMap));
        Assertions.assertEquals(7, patternSource.inferParallelism(adminClient));
    }

    @Test
    void testInferParallelismRespectsIgnoreNoLeaderPartition() {
        AdminClient adminClient = Mockito.mock(AdminClient.class);
        Map<String, List<TopicPartitionInfo>> topicPartitions = new HashMap<>();
        // 3 partitions with leader + 2 partitions without leader = 5 total
        topicPartitions.put("topic_no_leader", createPartitions(3, 2));
        stubDescribeTopics(adminClient, topicPartitions);

        Map<String, Object> includeNoLeader = new HashMap<>();
        includeNoLeader.put("bootstrap.servers", "localhost:9092");
        includeNoLeader.put("topic", "topic_no_leader");
        includeNoLeader.put("ignore_no_leader_partition", false);
        Assertions.assertEquals(
                5,
                new KafkaSource(ReadonlyConfig.fromMap(includeNoLeader))
                        .inferParallelism(adminClient));

        Map<String, Object> ignoreNoLeader = new HashMap<>();
        ignoreNoLeader.put("bootstrap.servers", "localhost:9092");
        ignoreNoLeader.put("topic", "topic_no_leader");
        ignoreNoLeader.put("ignore_no_leader_partition", true);
        Assertions.assertEquals(
                3,
                new KafkaSource(ReadonlyConfig.fromMap(ignoreNoLeader))
                        .inferParallelism(adminClient));
    }

    @Test
    void testInferParallelismFallsBackToOneOnFailureOrNoMatchingTopics() {
        AdminClient failingAdminClient = Mockito.mock(AdminClient.class);
        KafkaFutureImpl<TopicDescription> failedFuture = new KafkaFutureImpl<>();
        failedFuture.completeExceptionally(new RuntimeException("broker unreachable"));
        Mockito.when(failingAdminClient.describeTopics(Mockito.any(Collection.class)))
                .thenReturn(
                        DescribeTopicsResult.ofTopicNames(
                                Collections.singletonMap("topic_err", failedFuture)));

        KafkaSource failingSource = new KafkaSource(baseConfig("topic_err"));
        Assertions.assertEquals(1, failingSource.inferParallelism(failingAdminClient));

        AdminClient emptyPatternAdminClient = Mockito.mock(AdminClient.class);
        ListTopicsResult emptyList = Mockito.mock(ListTopicsResult.class);
        Mockito.when(emptyList.names())
                .thenReturn(KafkaFuture.completedFuture(Collections.singleton("unrelated")));
        Mockito.when(emptyPatternAdminClient.listTopics()).thenReturn(emptyList);

        Map<String, Object> patternConfig = new HashMap<>();
        patternConfig.put("bootstrap.servers", "localhost:9092");
        patternConfig.put("topic", "no_match_.*");
        patternConfig.put("pattern", true);

        Assertions.assertEquals(
                1,
                new KafkaSource(ReadonlyConfig.fromMap(patternConfig))
                        .inferParallelism(emptyPatternAdminClient));
    }

    @Test
    @SuppressWarnings("unchecked")
    void testInferParallelismPropagatesInterruptionAsCancellation() throws Exception {
        AdminClient interruptedAdminClient = Mockito.mock(AdminClient.class);
        DescribeTopicsResult describeTopicsResult = Mockito.mock(DescribeTopicsResult.class);
        KafkaFuture<Map<String, TopicDescription>> interruptedFuture =
                Mockito.mock(KafkaFuture.class);
        Mockito.when(interruptedFuture.get(Mockito.anyLong(), Mockito.any(TimeUnit.class)))
                .thenThrow(new InterruptedException("submission cancelled"));
        Mockito.when(describeTopicsResult.allTopicNames()).thenReturn(interruptedFuture);
        Mockito.when(interruptedAdminClient.describeTopics(Mockito.any(Collection.class)))
                .thenReturn(describeTopicsResult);

        KafkaSource source = new KafkaSource(baseConfig("topic_interrupt"));
        try {
            Assertions.assertThrows(
                    CancellationException.class,
                    () -> source.inferParallelism(interruptedAdminClient));
            Assertions.assertTrue(
                    Thread.currentThread().isInterrupted(),
                    "interrupt status must be preserved when inference is cancelled");
        } finally {
            Thread.interrupted();
        }
    }

    private static ReadonlyConfig baseConfig(String topic) {
        Map<String, Object> configMap = new HashMap<>();
        configMap.put("bootstrap.servers", "localhost:9092");
        configMap.put("topic", topic);
        configMap.put("group.id", "test-group");
        return ReadonlyConfig.fromMap(configMap);
    }

    private static List<TopicPartitionInfo> createPartitions(
            int withLeaderCount, int withoutLeaderCount) {
        List<TopicPartitionInfo> partitions = new ArrayList<>();
        int partitionId = 0;
        for (int i = 0; i < withLeaderCount; i++) {
            partitions.add(
                    new TopicPartitionInfo(
                            partitionId++,
                            new Node(1, "127.0.0.1", 9092),
                            Collections.emptyList(),
                            Collections.emptyList()));
        }
        for (int i = 0; i < withoutLeaderCount; i++) {
            partitions.add(
                    new TopicPartitionInfo(
                            partitionId++, null, Collections.emptyList(), Collections.emptyList()));
        }
        return partitions;
    }

    @SuppressWarnings("unchecked")
    private static void stubDescribeTopics(
            AdminClient adminClient, Map<String, List<TopicPartitionInfo>> topicPartitions) {
        Mockito.when(adminClient.describeTopics(Mockito.any(Collection.class)))
                .thenAnswer(
                        invocation -> {
                            Collection<String> requestedTopics = invocation.getArgument(0);
                            Map<String, KafkaFuture<TopicDescription>> result = new HashMap<>();
                            for (String topic : requestedTopics) {
                                List<TopicPartitionInfo> partitions = topicPartitions.get(topic);
                                if (partitions != null) {
                                    result.put(
                                            topic,
                                            KafkaFuture.completedFuture(
                                                    new TopicDescription(
                                                            topic, false, partitions)));
                                }
                            }
                            return DescribeTopicsResult.ofTopicNames(result);
                        });
    }
}
