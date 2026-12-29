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

package org.apache.seatunnel.connectors.seatunnel.kafka.source;

import org.apache.seatunnel.api.source.Collector;
import org.apache.seatunnel.api.source.SourceReader;
import org.apache.seatunnel.api.source.managed.PollContext;
import org.apache.seatunnel.api.source.managed.PollStatus;
import org.apache.seatunnel.api.table.catalog.TablePath;
import org.apache.seatunnel.api.table.type.SeaTunnelRow;
import org.apache.seatunnel.connectors.seatunnel.common.source.reader.RecordsWithSplitIds;
import org.apache.seatunnel.connectors.seatunnel.common.source.reader.SourceReaderOptions;
import org.apache.seatunnel.connectors.seatunnel.kafka.source.fetch.KafkaSourceFetcherManager;

import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.common.TopicPartition;

import org.junit.jupiter.api.Test;

import java.util.Collections;
import java.util.concurrent.LinkedBlockingQueue;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.mockito.Mockito.any;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.spy;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

class KafkaSourceReaderLaneTest {
    @Test
    @SuppressWarnings("unchecked")
    void legacyPollDoesNotDrainManagedCallbacksOrInstallNotifier() throws Exception {
        KafkaSourceFetcherManager fetcher = mock(KafkaSourceFetcherManager.class);
        LinkedBlockingQueue<RecordsWithSplitIds<ConsumerRecord<byte[], byte[]>>> queue =
                new LinkedBlockingQueue<>();
        KafkaSourceReader reader =
                spy(
                        new KafkaSourceReader(
                                queue,
                                fetcher,
                                (record, output, state) -> output.collect(new SeaTunnelRow(1)),
                                mock(SourceReaderOptions.class),
                                mock(KafkaSourceConfig.class),
                                mock(SourceReader.Context.class)));
        KafkaSourceSplit split =
                new KafkaSourceSplit(TablePath.DEFAULT, new TopicPartition("topic", 0), 0L, 1L);
        reader.addSplits(Collections.singletonList(split));
        RecordsWithSplitIds<ConsumerRecord<byte[], byte[]>> batch = mock(RecordsWithSplitIds.class);
        when(batch.nextSplit()).thenReturn(split.splitId());
        when(batch.nextRecordFromSplit())
                .thenReturn(new ConsumerRecord<>("topic", 0, 0L, new byte[0], new byte[0]));
        queue.add(batch);
        Collector<SeaTunnelRow> collector = mock(Collector.class);
        when(collector.getCheckpointLock()).thenReturn(new Object());
        reader.pollNext(collector);
        verify(collector).collect(any(SeaTunnelRow.class));
        verify(reader, never()).drainAsyncCompletions();
        verify(fetcher, never()).setAvailabilityNotifier(any());
    }

    @Test
    @SuppressWarnings("unchecked")
    void managedPollActivatesNotificationsAndDrainsCompletions() throws Exception {
        KafkaSourceFetcherManager fetcher = mock(KafkaSourceFetcherManager.class);
        KafkaSourceReader reader =
                spy(
                        new KafkaSourceReader(
                                new LinkedBlockingQueue<>(),
                                fetcher,
                                (record, output, state) -> {},
                                mock(SourceReaderOptions.class),
                                mock(KafkaSourceConfig.class),
                                mock(SourceReader.Context.class)));
        reader.activateManagedRuntime();
        verify(fetcher).setAvailabilityNotifier(any());
        assertEquals(
                PollStatus.NOTHING_AVAILABLE,
                reader.pollNextManaged(mock(Collector.class), mock(PollContext.class)));
        verify(reader).drainAsyncCompletions();
    }
}
