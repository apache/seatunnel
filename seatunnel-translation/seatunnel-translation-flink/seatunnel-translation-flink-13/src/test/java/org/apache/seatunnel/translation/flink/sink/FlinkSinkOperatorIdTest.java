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

package org.apache.seatunnel.translation.flink.sink;

import org.apache.seatunnel.api.serialization.DefaultSerializer;
import org.apache.seatunnel.api.serialization.Serializer;
import org.apache.seatunnel.api.sink.SeaTunnelSink;
import org.apache.seatunnel.api.sink.SinkAggregatedCommitter;
import org.apache.seatunnel.api.sink.SinkCommitter;
import org.apache.seatunnel.api.sink.SinkWriter;
import org.apache.seatunnel.api.table.type.SeaTunnelRow;

import org.apache.flink.runtime.jobgraph.JobVertex;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;

import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.mockito.Mockito;

import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Optional;

class FlinkSinkOperatorIdTest {

    @ParameterizedTest
    @CsvSource({"Kafka,1", "Kafka,2", "Doris,1", "Doris,2"})
    void testKafkaAndDorisKeepTheOperatorsOfTheirFormerLocalCommitter(
            String pluginName, int parallelism) {
        List<String> former = operators(new TestSink("Former", true), parallelism);
        // source, map, writer and committer
        Assertions.assertEquals(4, former.size(), former.toString());
        Assertions.assertEquals(former, operators(new TestSink(pluginName, false), parallelism));
    }

    private static List<String> operators(TestSink sink, int parallelism) {
        StreamExecutionEnvironment env = StreamExecutionEnvironment.getExecutionEnvironment();
        env.setParallelism(parallelism);
        env.fromSequence(0, 1)
                .map(value -> new SeaTunnelRow(new Object[] {value}))
                .sinkTo(new FlinkSink<>(sink, Collections.emptyList(), parallelism))
                .name("sink");
        List<String> operators = new ArrayList<>();
        for (JobVertex vertex : env.getStreamGraph().getJobGraph().getVertices()) {
            vertex.getOperatorIDs()
                    .forEach(
                            id ->
                                    operators.add(
                                            vertex.getName() + " " + id.getGeneratedOperatorID()));
        }
        return operators;
    }

    /** Has either the local committer of an earlier release or an aggregated committer. */
    private static final class TestSink
            implements SeaTunnelSink<SeaTunnelRow, String, String, String> {
        private final String pluginName;
        private final boolean localCommitter;

        private TestSink(String pluginName, boolean localCommitter) {
            this.pluginName = pluginName;
            this.localCommitter = localCommitter;
        }

        @Override
        public String getPluginName() {
            return pluginName;
        }

        @Override
        public SinkWriter<SeaTunnelRow, String, String> createWriter(SinkWriter.Context context) {
            throw new UnsupportedOperationException();
        }

        @Override
        public Optional<SinkCommitter<String>> createCommitter() {
            return localCommitter
                    ? Optional.of(Mockito.mock(SinkCommitter.class))
                    : Optional.empty();
        }

        @Override
        public Optional<SinkAggregatedCommitter<String, String>> createAggregatedCommitter() {
            return localCommitter
                    ? Optional.empty()
                    : Optional.of(Mockito.mock(SinkAggregatedCommitter.class));
        }

        @Override
        public Optional<Serializer<String>> getWriterStateSerializer() {
            return Optional.of(new DefaultSerializer<>());
        }

        @Override
        public Optional<Serializer<String>> getCommitInfoSerializer() {
            return Optional.of(new DefaultSerializer<>());
        }

        @Override
        public Optional<Serializer<String>> getAggregatedCommitInfoSerializer() {
            return Optional.of(new DefaultSerializer<>());
        }
    }
}
