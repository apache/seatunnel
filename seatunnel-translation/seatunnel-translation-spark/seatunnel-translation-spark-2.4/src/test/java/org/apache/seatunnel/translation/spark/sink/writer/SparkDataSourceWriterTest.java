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

package org.apache.seatunnel.translation.spark.sink.writer;

import org.apache.seatunnel.api.sink.SeaTunnelSink;
import org.apache.seatunnel.api.sink.SinkAggregatedCommitter;
import org.apache.seatunnel.api.table.catalog.CatalogTable;
import org.apache.seatunnel.api.table.type.SeaTunnelRow;

import org.apache.spark.sql.sources.v2.writer.WriterCommitMessage;

import org.junit.jupiter.api.Test;

import java.util.Collections;
import java.util.Optional;

import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

class SparkDataSourceWriterTest {

    @Test
    @SuppressWarnings("unchecked")
    void testAbortSkipsTheMessageOfAFailedPartition() throws Exception {
        SinkAggregatedCommitter<String, String> committer = mock(SinkAggregatedCommitter.class);
        when(committer.combine(Collections.singletonList("prepared"))).thenReturn("combined");
        SeaTunnelSink<SeaTunnelRow, Void, String, String> sink = mock(SeaTunnelSink.class);
        when(sink.createAggregatedCommitter()).thenReturn(Optional.of(committer));
        SparkDataSourceWriter<Void, String, String> writer =
                new SparkDataSourceWriter<>(sink, new CatalogTable[0], "job", 2);

        // Spark passes null for a partition that failed before it returned its message
        writer.abort(new WriterCommitMessage[] {new SparkWriterCommitMessage<>("prepared"), null});

        verify(committer).abort(Collections.singletonList("combined"));
    }
}
