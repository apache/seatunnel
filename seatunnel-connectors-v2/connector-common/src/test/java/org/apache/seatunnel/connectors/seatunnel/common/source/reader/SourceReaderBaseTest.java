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

package org.apache.seatunnel.connectors.seatunnel.common.source.reader;

import org.apache.seatunnel.api.configuration.ReadonlyConfig;
import org.apache.seatunnel.api.source.Boundedness;
import org.apache.seatunnel.api.source.Collector;
import org.apache.seatunnel.api.source.SourceReader;
import org.apache.seatunnel.api.source.SourceSplit;
import org.apache.seatunnel.connectors.seatunnel.common.source.reader.fetcher.SingleThreadFetcherManager;
import org.apache.seatunnel.connectors.seatunnel.common.source.reader.splitreader.SplitReader;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

import java.io.IOException;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.atomic.AtomicBoolean;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

@Timeout(30)
class SourceReaderBaseTest {

    /**
     * The fetcher fails after the error check at the start of pollNext and is gone before the end
     * check. The reader must report the failure and must not signal its normal end.
     */
    @Test
    void testFetchFailureBeforeEndCheckIsNotANormalEnd() throws Exception {
        IOException failure = new IOException("read failed");
        CountDownLatch failNow = new CountDownLatch(1);
        SplitReader<String, SourceSplit> splitReader = mock(SplitReader.class);
        when(splitReader.fetch())
                .thenAnswer(
                        invocation -> {
                            failNow.await();
                            throw failure;
                        });
        SourceReader.Context context = boundedContext();
        TestReader reader = new TestReader(splitReader, context, failNow);
        try {
            reader.addSplits(Collections.singletonList(() -> "split"));
            reader.handleNoMoreSplits();

            RuntimeException error =
                    assertThrows(
                            RuntimeException.class, () -> reader.pollNext(mock(Collector.class)));
            assertSame(failure, error.getCause().getCause().getCause());
            verify(context, never()).signalNoMoreElement();
        } finally {
            reader.close();
        }
    }

    @Test
    void testNormalEndAfterAllRecordsAreRead() throws Exception {
        SplitReader<String, SourceSplit> splitReader = mock(SplitReader.class);
        when(splitReader.fetch())
                .thenReturn(
                        new RecordsBySplits<>(
                                Collections.singletonMap("split", Arrays.asList("a", "b")),
                                Collections.singleton("split")));
        SourceReader.Context context = boundedContext();
        AtomicBoolean ended = new AtomicBoolean();
        doAnswer(
                        invocation -> {
                            ended.set(true);
                            return null;
                        })
                .when(context)
                .signalNoMoreElement();
        TestCollector collector = new TestCollector();
        TestReader reader = new TestReader(splitReader, context, new CountDownLatch(1));
        try {
            reader.addSplits(Collections.singletonList(() -> "split"));
            reader.handleNoMoreSplits();
            while (!ended.get()) {
                reader.pollNext(collector);
            }
            assertEquals(Arrays.asList("a", "b"), collector.records);
            verify(context, times(1)).signalNoMoreElement();
        } finally {
            reader.close();
        }
    }

    private static SourceReader.Context boundedContext() {
        SourceReader.Context context = mock(SourceReader.Context.class);
        when(context.getBoundedness()).thenReturn(Boundedness.BOUNDED);
        return context;
    }

    private static class TestCollector implements Collector<String> {
        private final List<String> records = new ArrayList<>();

        @Override
        public void collect(String record) {
            records.add(record);
        }

        @Override
        public Object getCheckpointLock() {
            return this;
        }
    }

    private static class TestReader
            extends SourceReaderBase<String, String, SourceSplit, SourceSplit> {

        TestReader(
                SplitReader<String, SourceSplit> splitReader,
                SourceReader.Context context,
                CountDownLatch endCheckStarted) {
            this(new LinkedBlockingQueue<>(), splitReader, context, endCheckStarted);
        }

        private TestReader(
                BlockingQueue<RecordsWithSplitIds<String>> queue,
                SplitReader<String, SourceSplit> splitReader,
                SourceReader.Context context,
                CountDownLatch endCheckStarted) {
            super(
                    queue,
                    new SingleThreadFetcherManager<String, SourceSplit>(queue, () -> splitReader) {
                        @Override
                        public boolean maybeShutdownFinishedFetchers() {
                            endCheckStarted.countDown();
                            while (!super.maybeShutdownFinishedFetchers()) {
                                Thread.yield();
                            }
                            return true;
                        }
                    },
                    (element, output, state) -> output.collect(element),
                    new SourceReaderOptions(ReadonlyConfig.fromMap(Collections.emptyMap())),
                    context);
        }

        @Override
        protected void onSplitFinished(Map<String, SourceSplit> finishedSplits) {}

        @Override
        protected SourceSplit initializedState(SourceSplit split) {
            return split;
        }

        @Override
        protected SourceSplit toSplitType(String splitId, SourceSplit state) {
            return state;
        }

        @Override
        public void notifyCheckpointComplete(long checkpointId) {}
    }
}
