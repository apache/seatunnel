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
package org.apache.seatunnel.api.source;

import org.apache.seatunnel.api.common.metrics.MetricsContext;
import org.apache.seatunnel.api.event.EventListener;

import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.Deque;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ConcurrentLinkedDeque;
import java.util.concurrent.atomic.AtomicLong;

/**
 * A file-like source that adopts the progress contract, and the loop an engine runs to collect it.
 * The reader and the enumerator are the examples of {@code docs/en/developer/source-progress.md}.
 */
class SourceMetricsAdoptionExampleTest {

    @Test
    void aReaderWithTwoSplitsKeepsThePositionAndItsSplitTogether() {
        AtomicLong clock = new AtomicLong(100);
        FileReader reader = new FileReader(clock);
        List<String> emitted = new ArrayList<>();
        Collector<String> output = collector(emitted);

        reader.addSplits(
                Arrays.asList(
                        new FileSplit("a.csv", "a1", "a2"), new FileSplit("b.csv", "b1", "b2")));
        assertReader(reader, "UNKNOWN", null, null, 0, 0);

        reader.pollNext(output); // opens a.csv, nothing is emitted
        assertReader(reader, "READING", "a.csv", null, 0, 0);

        clock.set(110);
        reader.pollNext(output); // a1
        assertReader(reader, "READING", "a.csv", "a.csv", 1, 110);

        clock.set(120);
        reader.pollNext(output); // a2
        assertReader(reader, "READING", "a.csv", "a.csv", 2, 120);

        clock.set(130);
        reader.pollNext(output); // a.csv is finished, b.csv is opened, nothing is emitted
        assertReader(reader, "READING", "a.csv", "a.csv", 2, 120);

        clock.set(140);
        reader.pollNext(output); // b1
        assertReader(reader, "READING", "b.csv", "b.csv", 1, 140);

        clock.set(150);
        reader.pollNext(output); // b2
        reader.handleNoMoreSplits();
        clock.set(160);
        reader.pollNext(output); // drained after the no-more-splits signal
        assertReader(reader, "COMPLETED", "b.csv", "b.csv", 2, 150);
        Assertions.assertEquals(Arrays.asList("a1", "a2", "b1", "b2"), emitted);
    }

    @Test
    void aReaderIsNotCompletedBeforeItIsToldThatNoMoreSplitsFollow() {
        AtomicLong clock = new AtomicLong(100);
        FileReader reader = new FileReader(clock);
        Collector<String> output = collector(new ArrayList<>());

        reader.addSplits(Collections.singletonList(new FileSplit("a.csv", "a1")));
        reader.pollNext(output);
        reader.pollNext(output); // a1
        SourceReaderMetrics afterLastRow = reader.getReaderMetrics();

        clock.set(500);
        reader.pollNext(output); // drained, but another split may still arrive: goes idle
        SourceReaderMetrics idle = reader.getReaderMetrics();
        Assertions.assertNotSame(afterLastRow, idle);
        assertReader(reader, "READING", "a.csv", "a.csv", 1, 100);

        reader.pollNext(output); // still idle
        Assertions.assertSame(idle, reader.getReaderMetrics());

        reader.handleNoMoreSplits();
        clock.set(900);
        reader.pollNext(output);
        assertReader(reader, "COMPLETED", "a.csv", "a.csv", 1, 100);
        SourceReaderMetrics completed = reader.getReaderMetrics();

        reader.pollNext(output);
        Assertions.assertSame(completed, reader.getReaderMetrics());
    }

    @Test
    void anEnumeratorCountsAReturnedSplitOnce() {
        RecordingContext context = new RecordingContext();
        FileEnumerator enumerator =
                new FileEnumerator(
                        context, Arrays.asList(new FileSplit("a.csv"), new FileSplit("b.csv")));
        Assertions.assertNull(enumerator.getEnumeratorMetrics());

        enumerator.open();
        assertEnumerator(enumerator, "ASSIGNING", 2, 0);
        Assertions.assertEquals(2, enumerator.currentUnassignedSplitSize());

        enumerator.registerReader(0);
        enumerator.handleSplitRequest(0);
        assertEnumerator(enumerator, "COMPLETED", 0, 2);

        enumerator.addSplitsBack(Collections.singletonList(new FileSplit("a.csv")), 0);
        assertEnumerator(enumerator, "ASSIGNING", 1, 1);
        Assertions.assertEquals(1, enumerator.currentUnassignedSplitSize());

        enumerator.handleSplitRequest(1);
        assertEnumerator(enumerator, "COMPLETED", 0, 2);
        Assertions.assertEquals(
                Arrays.asList("0:a.csv", "0:b.csv", "1:a.csv"), context.assignments);
    }

    @Test
    void anEngineCollectsOnlyFromComponentsThatReport() {
        FileReader reporting = new FileReader(new AtomicLong(1));
        PlainReader silent = new PlainReader();

        List<SourceReaderMetrics> batch = sampleReaders(Arrays.asList(silent, reporting));

        Assertions.assertNull(silent.getReaderMetrics());
        Assertions.assertNull(new PlainEnumerator().getEnumeratorMetrics());
        Assertions.assertEquals(1, batch.size());
        Assertions.assertSame(reporting.getReaderMetrics(), batch.get(0));
    }

    /** What an engine does on its sampling thread: read each published snapshot, nothing else. */
    private static List<SourceReaderMetrics> sampleReaders(
            List<? extends SourceReader<?, ?>> readers) {
        List<SourceReaderMetrics> batch = new ArrayList<>();
        for (SourceReader<?, ?> reader : readers) {
            SourceReaderMetrics metrics = reader.getReaderMetrics();
            if (metrics != null) {
                batch.add(metrics);
            }
        }
        return batch;
    }

    private static void assertReader(
            FileReader reader,
            String phase,
            String splitId,
            String path,
            long rows,
            long changedAt) {
        SourceReaderMetrics metrics = reader.getReaderMetrics();
        Assertions.assertEquals(phase, metrics.getPhase());
        Assertions.assertEquals(splitId, metrics.getActiveSplitId());
        Assertions.assertEquals(changedAt, metrics.getLastPositionChangeAt());
        Assertions.assertNull(metrics.getLastSourceEventAt());
        if (path == null) {
            Assertions.assertEquals(
                    MetricAccuracy.UNAVAILABLE, metrics.getPosition().getAccuracy());
            return;
        }
        Assertions.assertEquals(MetricAccuracy.EXACT, metrics.getPosition().getAccuracy());
        SourcePosition position = metrics.getPosition().getValue();
        Assertions.assertEquals("FILE", position.getFamily());
        Assertions.assertEquals(path, position.getCoordinates().get("path"));
        Assertions.assertEquals(Long.toString(rows), position.getCoordinates().get("rows"));
    }

    private static void assertEnumerator(
            FileEnumerator enumerator, String phase, int pending, int assigned) {
        SourceEnumeratorMetrics metrics = enumerator.getEnumeratorMetrics();
        Assertions.assertEquals(phase, metrics.getPhase());
        Assertions.assertEquals(pending, metrics.getPendingSplitCount().getValue());
        Assertions.assertEquals(assigned, metrics.getAssignedSplitCount().getValue());
        Assertions.assertEquals(assigned, metrics.getInFlightSplitCount().getValue());
        Assertions.assertEquals(
                MetricAccuracy.UNSUPPORTED, metrics.getCompletedSplitCount().getAccuracy());
        Assertions.assertEquals(0, metrics.getUnsplitUnitCount().getValue());
    }

    private static Collector<String> collector(List<String> emitted) {
        return new Collector<String>() {
            @Override
            public void collect(String record) {
                emitted.add(record);
            }

            @Override
            public Object getCheckpointLock() {
                return this;
            }
        };
    }

    private static final class FileSplit implements SourceSplit {
        private final String path;
        private final List<String> rows;

        private FileSplit(String path, String... rows) {
            this.path = path;
            this.rows = Arrays.asList(rows);
        }

        @Override
        public String splitId() {
            return path;
        }
    }

    /** Reads its files one after another and publishes a snapshot after each emitted row. */
    private static final class FileReader extends PlainReader {
        private final AtomicLong clock;
        private final Deque<FileSplit> splits = new ConcurrentLinkedDeque<>();
        private FileSplit current;
        private int nextRow;
        private boolean idle;
        private boolean completed;
        private volatile boolean noMoreSplits;

        // The last emitted row. Written by the task thread only.
        private String positionSplitId;
        private long positionRows;
        private long positionChangedAt;

        // The only state the sampling thread reads.
        private volatile SourceReaderMetrics metrics;

        private FileReader(AtomicLong clock) {
            this.clock = clock;
            publish(SourceReaderMetrics.PHASE_UNKNOWN);
        }

        @Override
        public void addSplits(List<FileSplit> newSplits) {
            splits.addAll(newSplits);
        }

        @Override
        public void handleNoMoreSplits() {
            noMoreSplits = true;
        }

        @Override
        public void pollNext(Collector<String> output) {
            if (current == null || nextRow == current.rows.size()) {
                FileSplit next = splits.poll();
                if (next != null) {
                    // Opening the next file emits nothing, so a position that was already
                    // reported keeps describing the last emitted row and the file it came from.
                    current = next;
                    nextRow = 0;
                    idle = false;
                    publish(SourceReaderMetrics.PHASE_READING);
                } else if (noMoreSplits) {
                    if (!completed) {
                        completed = true;
                        publish(SourceReaderMetrics.PHASE_COMPLETED);
                    }
                } else if (!idle) {
                    // Going idle publishes once. The position and its time stay as they are.
                    idle = true;
                    publish(
                            current == null
                                    ? SourceReaderMetrics.PHASE_UNKNOWN
                                    : SourceReaderMetrics.PHASE_READING);
                }
                return;
            }
            output.collect(current.rows.get(nextRow++));
            positionSplitId = current.splitId();
            positionRows = nextRow;
            positionChangedAt = clock.get();
            publish(SourceReaderMetrics.PHASE_READING);
        }

        @Override
        public SourceReaderMetrics getReaderMetrics() {
            return metrics;
        }

        private void publish(String phase) {
            MetricValue<SourcePosition> position = MetricValue.unavailable();
            if (positionSplitId != null) {
                Map<String, String> coordinates = new LinkedHashMap<>();
                coordinates.put("path", positionSplitId);
                coordinates.put("rows", Long.toString(positionRows));
                position = MetricValue.exact(new SourcePosition("FILE", 1, coordinates));
            }
            String activeSplitId = positionSplitId;
            if (activeSplitId == null && current != null) {
                activeSplitId = current.splitId(); // no position yet: the file being read
            }
            metrics =
                    new SourceReaderMetrics(
                            phase,
                            activeSplitId,
                            position,
                            positionChangedAt,
                            null,
                            Collections.emptyMap());
        }
    }

    /** Hands out files and republishes its counts wherever its split state changes. */
    private static final class FileEnumerator extends PlainEnumerator {
        private final Context<FileSplit> context;
        private final List<FileSplit> files;
        private final Map<String, FileSplit> pending = new LinkedHashMap<>();
        private final Map<String, FileSplit> assigned = new LinkedHashMap<>();

        // The only state the sampling thread reads.
        private volatile SourceEnumeratorMetrics metrics;

        private FileEnumerator(Context<FileSplit> context, List<FileSplit> files) {
            this.context = context;
            this.files = files;
        }

        @Override
        public synchronized void open() {
            files.forEach(file -> pending.put(file.splitId(), file));
            publish();
        }

        @Override
        public synchronized void handleSplitRequest(int subtaskId) {
            List<FileSplit> splits = new ArrayList<>(pending.values());
            pending.clear();
            splits.forEach(split -> assigned.put(split.splitId(), split));
            context.assignSplit(subtaskId, splits);
            publish();
        }

        @Override
        public synchronized void addSplitsBack(List<FileSplit> splits, int subtaskId) {
            for (FileSplit split : splits) {
                assigned.remove(split.splitId());
                pending.put(split.splitId(), split);
            }
            publish();
        }

        @Override
        public synchronized int currentUnassignedSplitSize() {
            return pending.size();
        }

        @Override
        public SourceEnumeratorMetrics getEnumeratorMetrics() {
            return metrics;
        }

        private void publish() {
            int pendingCount = pending.size();
            int assignedCount = assigned.size();
            metrics =
                    new SourceEnumeratorMetrics(
                            pendingCount == 0
                                    ? SourceEnumeratorMetrics.PHASE_COMPLETED
                                    : SourceEnumeratorMetrics.PHASE_ASSIGNING,
                            MetricValue.exact(pendingCount),
                            MetricValue.exact(assignedCount),
                            // No reader tells this enumerator that a file is finished.
                            MetricValue.exact(assignedCount),
                            MetricValue.unsupported(),
                            // A file is a split, so nothing waits to be split.
                            MetricValue.exact(0),
                            Collections.emptyMap());
        }
    }

    /** A reader that does not adopt the contract. */
    private static class PlainReader implements SourceReader<String, FileSplit> {
        @Override
        public void open() {}

        @Override
        public void close() {}

        @Override
        public void pollNext(Collector<String> output) {}

        @Override
        public List<FileSplit> snapshotState(long checkpointId) {
            return Collections.emptyList();
        }

        @Override
        public void addSplits(List<FileSplit> splits) {}

        @Override
        public void handleNoMoreSplits() {}

        @Override
        public void notifyCheckpointComplete(long checkpointId) {}
    }

    /** An enumerator that does not adopt the contract. */
    private static class PlainEnumerator implements SourceSplitEnumerator<FileSplit, Integer> {
        @Override
        public void open() {}

        @Override
        public void run() {}

        @Override
        public void close() {}

        @Override
        public void addSplitsBack(List<FileSplit> splits, int subtaskId) {}

        @Override
        public int currentUnassignedSplitSize() {
            return 0;
        }

        @Override
        public void handleSplitRequest(int subtaskId) {}

        @Override
        public void registerReader(int subtaskId) {}

        @Override
        public Integer snapshotState(long checkpointId) {
            return 0;
        }

        @Override
        public void notifyCheckpointComplete(long checkpointId) {}
    }

    private static final class RecordingContext
            implements SourceSplitEnumerator.Context<FileSplit> {
        private final List<String> assignments = new ArrayList<>();

        @Override
        public int currentParallelism() {
            return 2;
        }

        @Override
        public Set<Integer> registeredReaders() {
            return new LinkedHashSet<>(Arrays.asList(0, 1));
        }

        @Override
        public void assignSplit(int subtaskId, List<FileSplit> splits) {
            splits.forEach(split -> assignments.add(subtaskId + ":" + split.splitId()));
        }

        @Override
        public void signalNoMoreSplits(int subtask) {}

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
