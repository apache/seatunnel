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

package org.apache.seatunnel.connectors.seatunnel.file.source.split;

import org.apache.seatunnel.api.common.metrics.MetricsContext;
import org.apache.seatunnel.api.event.EventListener;
import org.apache.seatunnel.api.source.SourceEvent;
import org.apache.seatunnel.api.source.SourceSplitEnumerator;
import org.apache.seatunnel.connectors.seatunnel.file.source.FileSourceDocumentRouting;
import org.apache.seatunnel.connectors.seatunnel.file.source.state.FileSourceState;

import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

import lombok.extern.slf4j.Slf4j;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.stream.Collectors;

@Slf4j
public class FileSourceSplitEnumeratorTest {

    @Test
    void assignSplitRoundTest() {
        List<String> filePaths = new ArrayList<>();
        int fileSize = 10;
        int parallelism = 4;

        for (int i = 0; i < fileSize; i++) {
            filePaths.add("file" + i + ".txt");
        }

        Map<Integer, List<FileSourceSplit>> assignSplitMap = new HashMap<>();

        SourceSplitEnumerator.Context<FileSourceSplit> context =
                new CapturingEnumeratorContext(parallelism, assignSplitMap);

        FileSourceSplitEnumerator fileSourceSplitEnumerator =
                new FileSourceSplitEnumerator(context, filePaths);
        fileSourceSplitEnumerator.open();

        fileSourceSplitEnumerator.run();

        // check all files are assigned
        Assertions.assertEquals(fileSourceSplitEnumerator.currentUnassignedSplitSize(), 0);

        Set<FileSourceSplit> valueSet =
                assignSplitMap.values().stream().flatMap(List::stream).collect(Collectors.toSet());

        // check no duplicated assigned split
        Assertions.assertEquals(valueSet.size(), fileSize);

        // check file allocation balance
        for (int i = 1; i < parallelism; i++) {
            Assertions.assertTrue(
                    Math.abs(assignSplitMap.get(i).size() - assignSplitMap.get(i - 1).size()) <= 1,
                    "The number of files assigned to adjacent subtasks is more than 1.");
        }
    }

    @Test
    void assignSplitByDocumentRouteWhenDocumentRoutingEnabled() {
        List<String> filePaths = new ArrayList<>();
        filePaths.add("file:/tmp/knowledge/a.md");
        filePaths.add("file:/tmp/knowledge/b.md");
        filePaths.add("file:/tmp/knowledge/c.md");
        filePaths.add("file:/tmp/knowledge/d.md");

        int parallelism = 4;
        Map<Integer, List<FileSourceSplit>> assignSplitMap = new HashMap<>();
        SourceSplitEnumerator.Context<FileSourceSplit> context =
                new CapturingEnumeratorContext(parallelism, assignSplitMap);

        FileSourceSplitEnumerator fileSourceSplitEnumerator =
                new FileSourceSplitEnumerator(context, filePaths, true);
        fileSourceSplitEnumerator.open();

        fileSourceSplitEnumerator.run();

        for (String filePath : filePaths) {
            String documentId = FileSourceDocumentRouting.buildDocumentId(filePath);
            int expectedOwner = FileSourceDocumentRouting.routeBucket(documentId, parallelism);
            Assertions.assertTrue(
                    assignSplitMap.get(expectedOwner).stream()
                            .anyMatch(split -> split.getFilePath().equals(filePath)),
                    "File should be assigned to the reader that owns its document route bucket.");
        }
    }

    @Test
    void restoredEnumeratorKeepsDocumentRouteBucket() {
        List<String> filePaths = new ArrayList<>();
        filePaths.add("file:/tmp/knowledge/alpha.md");
        filePaths.add("file:/tmp/knowledge/beta.md");
        filePaths.add("file:/tmp/knowledge/gamma.md");

        int parallelism = 4;
        Map<Integer, List<FileSourceSplit>> firstAssignSplitMap = new HashMap<>();
        SourceSplitEnumerator.Context<FileSourceSplit> firstContext =
                new CapturingEnumeratorContext(parallelism, firstAssignSplitMap);
        FileSourceSplitEnumerator firstEnumerator =
                new FileSourceSplitEnumerator(firstContext, filePaths, true);
        firstEnumerator.open();
        firstEnumerator.run();
        Map<String, Integer> firstOwners = splitOwnersByPath(firstAssignSplitMap);

        // Checkpoint after alpha finished; beta and gamma are still pending on their readers
        // and are returned through addSplitsBack on restore, so the enumerator sees them
        // as unassigned again.
        FileSourceSplit finished = new FileSourceSplit("file:/tmp/knowledge/alpha.md");
        FileSourceState checkpointState =
                new FileSourceState(
                        firstAssignSplitMap.values().stream()
                                .flatMap(List::stream)
                                .collect(Collectors.toSet()));
        Map<Integer, List<FileSourceSplit>> restoredAssignSplitMap = new HashMap<>();
        SourceSplitEnumerator.Context<FileSourceSplit> restoredContext =
                new CapturingEnumeratorContext(parallelism, restoredAssignSplitMap);
        FileSourceSplitEnumerator restoredEnumerator =
                new FileSourceSplitEnumerator(restoredContext, filePaths, checkpointState, true);
        restoredEnumerator.open();
        for (Map.Entry<Integer, List<FileSourceSplit>> entry : firstAssignSplitMap.entrySet()) {
            List<FileSourceSplit> pending =
                    entry.getValue().stream()
                            .filter(split -> !split.equals(finished))
                            .collect(Collectors.toList());
            restoredEnumerator.addSplitsBack(pending, entry.getKey());
        }
        restoredEnumerator.run();

        Map<String, Integer> restoredOwners = splitOwnersByPath(restoredAssignSplitMap);
        Assertions.assertFalse(restoredOwners.containsKey(finished.getFilePath()));
        restoredOwners.forEach(
                (path, owner) -> Assertions.assertEquals(firstOwners.get(path), owner, path));
        Assertions.assertEquals(2, restoredOwners.size());
    }

    @Test
    void restoredEnumeratorDoesNotReassignCheckpointedSplits() {
        List<String> filePaths = new ArrayList<>();
        for (int i = 0; i < 6; i++) {
            filePaths.add("file" + i + ".txt");
        }
        int parallelism = 2;

        Map<Integer, List<FileSourceSplit>> firstAssignSplitMap = new HashMap<>();
        FileSourceSplitEnumerator firstEnumerator =
                new FileSourceSplitEnumerator(
                        new CapturingEnumeratorContext(parallelism, firstAssignSplitMap),
                        filePaths);
        firstEnumerator.open();
        firstEnumerator.run();
        FileSourceState checkpointState = firstEnumerator.snapshotState(1L);
        Assertions.assertEquals(6, checkpointState.getAssignedSplit().size());

        // Every file was handed out before the checkpoint; a restored enumerator must not
        // hand them out a second time.
        Map<Integer, List<FileSourceSplit>> restoredAssignSplitMap = new HashMap<>();
        FileSourceSplitEnumerator restoredEnumerator =
                new FileSourceSplitEnumerator(
                        new CapturingEnumeratorContext(parallelism, restoredAssignSplitMap),
                        filePaths,
                        checkpointState);
        restoredEnumerator.open();
        restoredEnumerator.run();

        Assertions.assertEquals(0, restoredEnumerator.currentUnassignedSplitSize());
        restoredAssignSplitMap.forEach(
                (reader, splits) ->
                        Assertions.assertTrue(
                                splits.isEmpty(),
                                "reader " + reader + " was re-assigned " + splits));
    }

    @Test
    void restoredEnumeratorReassignsOnlyReturnedSplits() {
        List<String> filePaths = new ArrayList<>();
        for (int i = 0; i < 4; i++) {
            filePaths.add("file" + i + ".txt");
        }
        int parallelism = 1;

        Map<Integer, List<FileSourceSplit>> firstAssignSplitMap = new HashMap<>();
        FileSourceSplitEnumerator firstEnumerator =
                new FileSourceSplitEnumerator(
                        new CapturingEnumeratorContext(parallelism, firstAssignSplitMap),
                        filePaths);
        firstEnumerator.open();
        firstEnumerator.run();
        FileSourceState checkpointState = firstEnumerator.snapshotState(1L);

        // The reader had finished file0 and file1 and still held file2 and file3 when the
        // checkpoint completed; on restore it returns the two pending splits.
        List<FileSourceSplit> pending =
                Arrays.asList(new FileSourceSplit("file2.txt"), new FileSourceSplit("file3.txt"));
        Map<Integer, List<FileSourceSplit>> restoredAssignSplitMap = new HashMap<>();
        FileSourceSplitEnumerator restoredEnumerator =
                new FileSourceSplitEnumerator(
                        new CapturingEnumeratorContext(parallelism, restoredAssignSplitMap),
                        filePaths,
                        checkpointState);
        restoredEnumerator.open();
        restoredEnumerator.addSplitsBack(pending, 0);
        Assertions.assertEquals(2, restoredEnumerator.currentUnassignedSplitSize());
        restoredEnumerator.run();

        Assertions.assertEquals(
                new HashSet<>(pending), new HashSet<>(restoredAssignSplitMap.get(0)));
        Assertions.assertEquals(0, restoredEnumerator.currentUnassignedSplitSize());
        Assertions.assertEquals(4, restoredEnumerator.snapshotState(2L).getAssignedSplit().size());
    }

    @Test
    void runningEnumeratorRedispatchesLateReturnToItsOwner() {
        List<String> filePaths = new ArrayList<>();
        for (int i = 0; i < 4; i++) {
            filePaths.add("file" + i + ".txt");
        }
        int parallelism = 2;
        Map<Integer, List<FileSourceSplit>> assignSplitMap = new HashMap<>();
        FileSourceSplitEnumerator enumerator =
                new FileSourceSplitEnumerator(
                        new CapturingEnumeratorContext(parallelism, assignSplitMap), filePaths);
        enumerator.open();
        enumerator.run();
        Map<String, Integer> owners = splitOwnersByPath(assignSplitMap);
        Assertions.assertEquals(4, owners.size());
        assignSplitMap.clear();

        // A reader that failed after run() hands one split back; only that split is dispatched
        // again, to the same owner, and the snapshot still covers every file.
        FileSourceSplit returned = new FileSourceSplit("file2.txt");
        enumerator.addSplitsBack(Collections.singletonList(returned), owners.get("file2.txt"));

        Map<String, Integer> redispatched = splitOwnersByPath(assignSplitMap);
        Assertions.assertEquals(
                Collections.singletonMap("file2.txt", owners.get("file2.txt")), redispatched);
        Assertions.assertEquals(0, enumerator.currentUnassignedSplitSize());
        Assertions.assertEquals(4, enumerator.snapshotState(1L).getAssignedSplit().size());
    }

    private static Map<String, Integer> splitOwnersByPath(
            Map<Integer, List<FileSourceSplit>> assignSplitMap) {
        Map<String, Integer> owners = new HashMap<>();
        assignSplitMap.forEach(
                (owner, splits) -> splits.forEach(split -> owners.put(split.getFilePath(), owner)));
        return owners;
    }

    private static class CapturingEnumeratorContext
            implements SourceSplitEnumerator.Context<FileSourceSplit> {

        private final int parallelism;
        private final Map<Integer, List<FileSourceSplit>> assignSplitMap;

        private CapturingEnumeratorContext(
                int parallelism, Map<Integer, List<FileSourceSplit>> assignSplitMap) {
            this.parallelism = parallelism;
            this.assignSplitMap = assignSplitMap;
        }

        @Override
        public int currentParallelism() {
            return parallelism;
        }

        @Override
        public Set<Integer> registeredReaders() {
            Set<Integer> readers = new HashSet<>();
            for (int i = 0; i < parallelism; i++) {
                readers.add(i);
            }
            return readers;
        }

        @Override
        public void assignSplit(int subtaskId, List<FileSourceSplit> splits) {
            assignSplitMap.computeIfAbsent(subtaskId, k -> new ArrayList<>()).addAll(splits);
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
