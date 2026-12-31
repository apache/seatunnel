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

package org.apache.seatunnel.connectors.seatunnel.azurecosmosdb.source;

import org.apache.seatunnel.api.common.metrics.MetricsContext;
import org.apache.seatunnel.api.configuration.ReadonlyConfig;
import org.apache.seatunnel.api.event.EventListener;
import org.apache.seatunnel.api.serialization.DefaultSerializer;
import org.apache.seatunnel.api.source.Boundedness;
import org.apache.seatunnel.api.source.Collector;
import org.apache.seatunnel.api.source.SourceEvent;
import org.apache.seatunnel.api.source.SourceReader;
import org.apache.seatunnel.api.source.SourceSplitEnumerator;
import org.apache.seatunnel.api.table.type.BasicType;
import org.apache.seatunnel.api.table.type.SeaTunnelDataType;
import org.apache.seatunnel.api.table.type.SeaTunnelRow;
import org.apache.seatunnel.api.table.type.SeaTunnelRowType;
import org.apache.seatunnel.connectors.seatunnel.azurecosmosdb.config.AzureCosmosDBConfig;

import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import org.mockito.Mockito;

import com.azure.cosmos.models.FeedResponse;

import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;

public class AzureCosmosDBSourceReaderTest {

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    @SuppressWarnings("unchecked")
    public void testReaderResumesAfterFirstPollOrDirectRestore(boolean directRestore)
            throws Exception {
        SourceSplitEnumerator.Context<AzureCosmosDBSourceSplit> context =
                Mockito.mock(SourceSplitEnumerator.Context.class);
        Mockito.when(context.currentParallelism()).thenReturn(2);
        Mockito.when(context.registeredReaders()).thenReturn(Set.of(0, 1));
        AzureCosmosDBSourceState checkpoint;
        try (AzureCosmosDBSourceSplitEnumerator original =
                new AzureCosmosDBSourceSplitEnumerator(context, null)) {
            original.run();
            checkpoint = original.snapshotState(1L);
        }
        Assertions.assertFalse(checkpoint.isShouldEnumerate());
        Assertions.assertTrue(checkpoint.getPendingSplits().isEmpty());

        Mockito.clearInvocations(context);
        RecordingCollector collector = new RecordingCollector();
        RecordingReaderContext readerContext = new RecordingReaderContext();
        FeedResponse<Object> page = Mockito.mock(FeedResponse.class);
        Mockito.when(page.getResults()).thenReturn(Collections.singletonList(Map.of("id", "2")));
        AzureCosmosDBSourceState completedCheckpoint;
        List<AzureCosmosDBSourceSplit> completedSplits;
        try (AzureCosmosDBSourceReader reader =
                        new AzureCosmosDBSourceReader(
                                readerContext, createConfig(1), createRowType()) {
                            @Override
                            FeedResponse<Object> fetchPage(String token) {
                                Assertions.assertEquals("after-first-page", token);
                                return page;
                            }
                        };
                AzureCosmosDBSourceSplitEnumerator restored =
                        new AzureCosmosDBSourceSplitEnumerator(context, roundTrip(checkpoint))) {
            connect(context, reader);
            List<AzureCosmosDBSourceSplit> splits =
                    Collections.singletonList(new AzureCosmosDBSourceSplit(0, "after-first-page"));
            if (directRestore) {
                reader.addSplits(splits);
            }
            restored.registerReader(0);
            restored.registerReader(1);
            restored.run();
            Mockito.verify(context).signalNoMoreSplits(1);
            Mockito.verify(context, Mockito.never()).signalNoMoreSplits(0);
            if (!directRestore) {
                reader.pollNext(collector);
                Assertions.assertEquals(0, readerContext.completions);
                restored.addSplitsBack(splits, 0);
            }
            reader.pollNext(collector);
            if (directRestore) {
                Assertions.assertEquals(1, readerContext.requests);
                restored.handleSplitRequest(0);
            }
            reader.pollNext(collector);
            reader.pollNext(collector);
            Assertions.assertEquals(Collections.singletonList("2"), collector.ids);
            Assertions.assertEquals(1, readerContext.completions);
            Mockito.verify(context).signalNoMoreSplits(0);
            completedCheckpoint = restored.snapshotState(2L);
            completedSplits = reader.snapshotState(2L);
        }

        // A completed scan must survive a second restore without querying the first page.
        RecordingReaderContext completedContext = new RecordingReaderContext();
        try (AzureCosmosDBSourceReader reader =
                        new AzureCosmosDBSourceReader(
                                completedContext, createConfig(1), createRowType());
                AzureCosmosDBSourceSplitEnumerator restored =
                        new AzureCosmosDBSourceSplitEnumerator(context, completedCheckpoint)) {
            connect(context, reader);
            restored.addSplitsBack(Collections.singletonList(roundTrip(completedSplits.get(0))), 0);
            restored.registerReader(0);
            restored.run();
            reader.pollNext(collector);
            Assertions.assertEquals(1, completedContext.completions);
            Assertions.assertEquals(Collections.singletonList("2"), collector.ids);
        }
    }

    @Test
    @SuppressWarnings("unchecked")
    public void testLegacyEmptyCheckpointFinishesAndRejectsLateDelivery() throws Exception {
        SourceSplitEnumerator.Context<AzureCosmosDBSourceSplit> context =
                Mockito.mock(SourceSplitEnumerator.Context.class);
        Mockito.when(context.currentParallelism()).thenReturn(1);
        Mockito.when(context.registeredReaders()).thenReturn(Collections.singleton(0));
        RecordingReaderContext readerContext = new RecordingReaderContext();
        try (AzureCosmosDBSourceReader reader =
                        new AzureCosmosDBSourceReader(
                                readerContext, createConfig(1), createRowType());
                AzureCosmosDBSourceSplitEnumerator restored =
                        new AzureCosmosDBSourceSplitEnumerator(
                                context,
                                new AzureCosmosDBSourceState(false, Collections.emptyMap()))) {
            connect(context, reader);
            restored.registerReader(0);
            restored.run();
            reader.pollNext(new RecordingCollector());
            Assertions.assertEquals(1, readerContext.completions);
            AzureCosmosDBSourceSplit late = new AzureCosmosDBSourceSplit(0, "token");
            Assertions.assertThrows(
                    IllegalStateException.class,
                    () -> restored.addSplitsBack(Collections.singletonList(late), 0));
            Assertions.assertEquals(
                    "token",
                    restored.snapshotState(2L)
                            .getPendingSplits()
                            .get(0)
                            .get(0)
                            .getContinuationToken());
        }
    }

    private static <T extends java.io.Serializable> T roundTrip(T state) throws Exception {
        DefaultSerializer<T> serializer = new DefaultSerializer<>();
        return serializer.deserialize(serializer.serialize(state));
    }

    private static void connect(
            SourceSplitEnumerator.Context<AzureCosmosDBSourceSplit> context,
            AzureCosmosDBSourceReader reader) {
        Mockito.doAnswer(
                        invocation -> {
                            reader.addSplits(invocation.getArgument(1));
                            return null;
                        })
                .when(context)
                .assignSplit(Mockito.eq(0), Mockito.anyList());
        Mockito.doAnswer(
                        invocation -> {
                            reader.handleNoMoreSplits();
                            return null;
                        })
                .when(context)
                .signalNoMoreSplits(0);
    }

    @Test
    public void testUsesConfiguredQueryPageSize() {
        AzureCosmosDBSourceReader reader =
                new AzureCosmosDBSourceReader(null, createConfig(37), createRowType());

        try {
            Assertions.assertEquals(37, reader.getQueryPageSize());
        } finally {
            reader.close();
        }
    }

    @Test
    public void testSplitCopyPreservesContinuationToken() {
        AzureCosmosDBSourceSplit split = new AzureCosmosDBSourceSplit(0, "token-1");

        AzureCosmosDBSourceSplit copiedSplit = split.copy();

        Assertions.assertEquals(split.getSplitId(), copiedSplit.getSplitId());
        Assertions.assertEquals(split.getContinuationToken(), copiedSplit.getContinuationToken());
    }

    @Test
    public void testRemoteFetchDoesNotHoldCheckpointLock() throws Exception {
        CountDownLatch fetchStarted = new CountDownLatch(1);
        CountDownLatch releaseFetch = new CountDownLatch(1);
        RecordingCollector collector = new RecordingCollector();
        BlockingFetchReader reader =
                new BlockingFetchReader(
                        createConfig(1), createRowType(), fetchStarted, releaseFetch);
        AtomicReference<Throwable> pollFailure = new AtomicReference<>();
        Thread pollThread =
                new Thread(
                        () -> {
                            try {
                                reader.pollNext(collector);
                            } catch (Throwable throwable) {
                                pollFailure.set(throwable);
                            }
                        });

        reader.addSplits(Collections.singletonList(new AzureCosmosDBSourceSplit(0)));
        pollThread.start();

        Assertions.assertTrue(fetchStarted.await(5, TimeUnit.SECONDS));

        ExecutorService checkpointThread = Executors.newSingleThreadExecutor();
        try {
            Future<Boolean> checkpointLockAcquired =
                    checkpointThread.submit(
                            () -> {
                                synchronized (collector.getCheckpointLock()) {
                                    return true;
                                }
                            });
            Assertions.assertTrue(checkpointLockAcquired.get(1, TimeUnit.SECONDS));
        } finally {
            releaseFetch.countDown();
            pollThread.join(TimeUnit.SECONDS.toMillis(5));
            checkpointThread.shutdownNow();
            reader.close();
        }

        Assertions.assertFalse(pollThread.isAlive());
        if (pollFailure.get() != null) {
            Assertions.fail(pollFailure.get());
        }
    }

    private AzureCosmosDBConfig createConfig(int maxItemCount) {
        Map<String, Object> schema = new HashMap<>();
        schema.put("fields", new HashMap<String, Object>());

        Map<String, Object> options = new HashMap<>();
        options.put("endpoint", "https://account.documents.azure.com:443/");
        options.put("primary_key", "account-key");
        options.put("database", "sales");
        options.put("container", "orders");
        options.put("query", "SELECT * FROM c");
        options.put("max_item_count", maxItemCount);
        options.put("schema", schema);
        return new AzureCosmosDBConfig(ReadonlyConfig.fromMap(options));
    }

    private SeaTunnelRowType createRowType() {
        return new SeaTunnelRowType(
                new String[] {"id"}, new SeaTunnelDataType[] {BasicType.STRING_TYPE});
    }

    private static class BlockingFetchReader extends AzureCosmosDBSourceReader {
        private final CountDownLatch fetchStarted;
        private final CountDownLatch releaseFetch;

        private BlockingFetchReader(
                AzureCosmosDBConfig config,
                SeaTunnelRowType rowType,
                CountDownLatch fetchStarted,
                CountDownLatch releaseFetch) {
            super(new RecordingReaderContext(), config, rowType);
            this.fetchStarted = fetchStarted;
            this.releaseFetch = releaseFetch;
        }

        @Override
        FeedResponse<Object> fetchPage(String continuationToken) {
            fetchStarted.countDown();
            try {
                if (!releaseFetch.await(5, TimeUnit.SECONDS)) {
                    throw new IllegalStateException("Timed out waiting to release fetch");
                }
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                throw new IllegalStateException("Interrupted while waiting to release fetch", e);
            }
            return null;
        }
    }

    private static class RecordingCollector implements Collector<SeaTunnelRow> {
        private final Object checkpointLock = new Object();
        private final List<Object> ids = new ArrayList<>();

        @Override
        public void collect(SeaTunnelRow record) {
            ids.add(record.getField(0));
        }

        @Override
        public Object getCheckpointLock() {
            return checkpointLock;
        }
    }

    private static class RecordingReaderContext implements SourceReader.Context {
        private int completions;
        private int requests;

        @Override
        public int getIndexOfSubtask() {
            return 0;
        }

        @Override
        public Boundedness getBoundedness() {
            return Boundedness.BOUNDED;
        }

        @Override
        public void signalNoMoreElement() {
            completions++;
        }

        @Override
        public void sendSplitRequest() {
            requests++;
        }

        @Override
        public void sendSourceEventToEnumerator(SourceEvent sourceEvent) {}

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
