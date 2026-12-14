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

package org.apache.seatunnel.engine.imap.storage.file.common;

import org.apache.seatunnel.engine.imap.storage.file.bean.IMapFileData;

import org.apache.hadoop.fs.Path;

import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;

class LatestMutationAccumulatorTest {

    @Test
    void shouldRetainAtMostOneMutationPerKey() {
        LatestMutationAccumulator accumulator = new LatestMutationAccumulator(null);

        for (int version = 0; version < 100_000; version++) {
            accumulator.accept(mutation("key-" + (version % 100), version, false));
        }

        Assertions.assertEquals(100, accumulator.size());
        Assertions.assertTrue(
                accumulator.values().stream()
                        .allMatch(mutation -> mutation.getTimestamp() >= 99_900));
    }

    @Test
    void shouldChooseNewerMutationRegardlessOfArrivalOrder() {
        LatestMutationAccumulator accumulator = new LatestMutationAccumulator(null);

        accumulator.accept(mutation("key", 20, false));
        accumulator.accept(mutation("key", 10, false));

        Assertions.assertEquals(1, accumulator.size());
        Assertions.assertEquals(20, accumulator.values().iterator().next().getTimestamp());
    }

    @Test
    void shouldKeepLastWrittenMutationWhenTimestampsCollideWithinOneWriter() {
        LatestMutationAccumulator accumulator = new LatestMutationAccumulator(null);

        accumulator.startFile(new Path("region"), 1);
        // IMapFileData#compareTo would keep "a" for the first key and the tombstone for the second.
        accumulator.accept(mutation("overwritten", "a", 10, false));
        accumulator.accept(mutation("overwritten", "b", 10, false));
        accumulator.accept(mutation("recreated", null, 10, true));
        accumulator.accept(mutation("recreated", "a", 10, false));
        accumulator.accept(mutation("removed", "a", 10, false));
        accumulator.accept(mutation("removed", null, 10, true));

        Assertions.assertEquals(3, accumulator.size());
        Assertions.assertEquals("b", value(latest(accumulator, "overwritten")));
        Assertions.assertEquals("a", value(latest(accumulator, "recreated")));
        Assertions.assertTrue(latest(accumulator, "removed").isDeleted());
    }

    @Test
    void shouldTakeMutationsAsOneFileWhenNoFileIsAnnounced() {
        LatestMutationAccumulator accumulator = new LatestMutationAccumulator(null);

        accumulator.accept(mutation("key", "a", 10, false));
        accumulator.accept(mutation("key", "b", 10, false));

        Assertions.assertEquals("b", value(latest(accumulator, "key")));
    }

    @Test
    void shouldCompareWritersByFieldsWhenTimestampsCollideBetweenThem() {
        IMapFileData[] first = {
            mutation("overwritten", "a", 10, false),
            mutation("overwritten", "c", 10, false),
            mutation("removed", "a", 10, false),
            mutation("updated", "a", 10, false)
        };
        IMapFileData[] second = {
            mutation("overwritten", "b", 10, false),
            mutation("removed", null, 10, true),
            mutation("updated", "b", 10, false),
            mutation("updated", "c", 11, false)
        };

        // The order in which the writers are read must not change the result.
        for (IMapFileData[][] writers : new IMapFileData[][][] {{first, second}, {second, first}}) {
            LatestMutationAccumulator accumulator = new LatestMutationAccumulator(null);
            for (IMapFileData[] writer : writers) {
                accumulator.startFile(new Path(writer == first ? "region-a" : "region-b"), 1);
                for (IMapFileData mutation : writer) {
                    accumulator.accept(mutation);
                }
            }

            Assertions.assertEquals(3, accumulator.size());
            // "a" was overwritten by its own writer, so only "c" is compared with "b".
            Assertions.assertEquals("b", value(latest(accumulator, "overwritten")));
            Assertions.assertTrue(latest(accumulator, "removed").isDeleted());
            Assertions.assertEquals("c", value(latest(accumulator, "updated")));
        }
    }

    /**
     * A file system lists the files of a writer in any order, and between the files of other
     * writers. What is retained must not depend on that order.
     */
    @Test
    void shouldRetainTheSameMutationsInWhicheverOrderTheFilesAreRead() {
        List<WalFile> files =
                Arrays.asList(
                        new WalFile(
                                "region-a",
                                1,
                                mutation("overwritten", "c", 10, false),
                                mutation("recreated", null, 10, true),
                                mutation("collided", "a", 10, false),
                                mutation("newer", "y", 11, false)),
                        new WalFile(
                                "region-a",
                                2,
                                mutation("overwritten", "a", 10, false),
                                mutation("recreated", "a", 10, false),
                                mutation("removed", "a", 10, false),
                                mutation("collided", "d", 10, false)),
                        // Written after file 2, although "10" sorts before "2".
                        new WalFile(
                                "region-a",
                                10,
                                mutation("overwritten", "b", 10, false),
                                mutation("removed", null, 10, true),
                                mutation("newer", "a", 10, false)),
                        new WalFile(
                                "region-b",
                                1,
                                mutation("collided", "c", 10, false),
                                mutation("newer", "b", 10, false)),
                        new WalFile(
                                "region-b",
                                2,
                                mutation("collided", "b", 10, false),
                                mutation("newer", "z", 11, false)));

        List<List<WalFile>> orders = new ArrayList<>();
        addEveryOrder(files, new ArrayList<>(), orders);
        Assertions.assertEquals(120, orders.size());
        for (List<WalFile> order : orders) {
            LatestMutationAccumulator accumulator = new LatestMutationAccumulator(null);
            for (WalFile file : order) {
                accumulator.startFile(new Path(file.writer), file.sequence);
                for (IMapFileData mutation : file.mutations) {
                    accumulator.accept(mutation);
                }
            }

            String read = "files read in the order " + order;
            Assertions.assertEquals(5, accumulator.size(), read);
            // region-a wrote "b" last. Compared by their fields "a" would be kept.
            Assertions.assertEquals("b", value(latest(accumulator, "overwritten")), read);
            Assertions.assertEquals("a", value(latest(accumulator, "recreated")), read);
            Assertions.assertTrue(latest(accumulator, "removed").isDeleted(), read);
            // Only "d" and "b", which the two writers wrote last, are compared.
            Assertions.assertEquals("b", value(latest(accumulator, "collided")), read);
            // The timestamp counts before the file, so "y" and "z" are compared.
            Assertions.assertEquals("y", value(latest(accumulator, "newer")), read);
        }
    }

    /** Adds every order of the remaining elements, each after the elements of the given order. */
    private static <T> void addEveryOrder(List<T> remaining, List<T> order, List<List<T>> orders) {
        if (remaining.isEmpty()) {
            orders.add(new ArrayList<>(order));
            return;
        }
        for (int i = 0; i < remaining.size(); i++) {
            List<T> others = new ArrayList<>(remaining);
            order.add(others.remove(i));
            addEveryOrder(others, order, orders);
            order.remove(order.size() - 1);
        }
    }

    /** The mutations of a file in the order in which its writer wrote them. */
    private static final class WalFile {
        private final String writer;
        private final long sequence;
        private final IMapFileData[] mutations;

        private WalFile(String writer, long sequence, IMapFileData... mutations) {
            this.writer = writer;
            this.sequence = sequence;
            this.mutations = mutations;
        }

        @Override
        public String toString() {
            return writer + "/" + sequence;
        }
    }

    private static IMapFileData latest(LatestMutationAccumulator accumulator, String key) {
        byte[] serializedKey = key.getBytes(StandardCharsets.UTF_8);
        return accumulator.values().stream()
                .filter(mutation -> Arrays.equals(serializedKey, mutation.getKey()))
                .findFirst()
                .orElseThrow(() -> new AssertionError("No mutation is retained for " + key));
    }

    private static String value(IMapFileData mutation) {
        return new String(mutation.getValue(), StandardCharsets.UTF_8);
    }

    private static IMapFileData mutation(String key, long timestamp, boolean deleted) {
        return mutation(key, "value-" + timestamp, timestamp, deleted);
    }

    private static IMapFileData mutation(
            String key, String value, long timestamp, boolean deleted) {
        return IMapFileData.builder()
                .key(key.getBytes(StandardCharsets.UTF_8))
                .keyClassName(String.class.getName())
                .value(value == null ? null : value.getBytes(StandardCharsets.UTF_8))
                .valueClassName(value == null ? null : String.class.getName())
                .timestamp(timestamp)
                .deleted(deleted)
                .build();
    }
}
