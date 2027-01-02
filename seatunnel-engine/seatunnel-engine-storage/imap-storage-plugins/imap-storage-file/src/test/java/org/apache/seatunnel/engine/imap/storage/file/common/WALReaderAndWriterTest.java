/*
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements.  See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership.  The ASF licenses this file
 * to you under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance
 * with the License.  You may obtain a copy of the License at
 *
 *   http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing,
 * software distributed under the License is distributed on an
 * "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
 * KIND, either express or implied.  See the License for the
 * specific language governing permissions and limitations
 * under the License.
 *
 */

package org.apache.seatunnel.engine.imap.storage.file.common;

import org.apache.seatunnel.engine.common.job.JobResult;
import org.apache.seatunnel.engine.common.job.JobStatus;
import org.apache.seatunnel.engine.common.job.JobStatusData;
import org.apache.seatunnel.engine.imap.storage.api.ExpirableValue;
import org.apache.seatunnel.engine.imap.storage.api.exception.IMapStorageException;
import org.apache.seatunnel.engine.imap.storage.file.bean.IMapFileData;
import org.apache.seatunnel.engine.imap.storage.file.compaction.CompactionDeferredException;
import org.apache.seatunnel.engine.imap.storage.file.compaction.CompactionPlan;
import org.apache.seatunnel.engine.imap.storage.file.compaction.ConcurrentCompactionException;
import org.apache.seatunnel.engine.imap.storage.file.compaction.HdfsCompactionStorage;
import org.apache.seatunnel.engine.imap.storage.file.compaction.RegionCompactionPlanner;
import org.apache.seatunnel.engine.imap.storage.file.config.CompactionConfig;
import org.apache.seatunnel.engine.imap.storage.file.config.FileConfiguration;
import org.apache.seatunnel.engine.imap.storage.file.wal.reader.DefaultReader;
import org.apache.seatunnel.engine.imap.storage.file.wal.reader.IFileReader.RecordConsumer;
import org.apache.seatunnel.engine.imap.storage.file.wal.writer.SegmentedHdfsWriter;
import org.apache.seatunnel.engine.serializer.api.Serializer;
import org.apache.seatunnel.engine.serializer.protobuf.ProtoStuffSerializer;

import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.fs.FSDataInputStream;
import org.apache.hadoop.fs.FSDataOutputStream;
import org.apache.hadoop.fs.FileStatus;
import org.apache.hadoop.fs.FileSystem;
import org.apache.hadoop.fs.FilterFileSystem;
import org.apache.hadoop.fs.Path;
import org.apache.hadoop.fs.RemoteIterator;

import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.condition.EnabledOnOs;

import java.io.IOException;
import java.io.InterruptedIOException;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collection;
import java.util.Collections;
import java.util.Comparator;
import java.util.HashMap;
import java.util.HashSet;
import java.util.Iterator;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;

import static org.awaitility.Awaitility.await;
import static org.junit.jupiter.api.condition.OS.LINUX;
import static org.junit.jupiter.api.condition.OS.MAC;

@EnabledOnOs({LINUX, MAC})
public class WALReaderAndWriterTest {

    private static FileSystem FS;
    private static final Path PARENT_PATH = new Path("/tmp/9/");
    private static final Path SAME_TIMESTAMP_TOMBSTONE_PATH =
            new Path("/tmp/imap-wal-same-timestamp-tombstone/");
    // A real pre-#9689 WAL file is not required to exercise the legacy path: the
    // relocated types (JobStatus, JobResult, JobStatusData) kept identical field
    // layout and enum ordinals across the #9689 move, and the static serialVersionUID
    // added later is skipped by ProtoStuff's RuntimeSchema, so the only wire difference
    // is the valueClassName string, which these fixtures set to the old names explicitly.
    // Replaying a captured pre-relocation WAL frame remains a welcome follow-up.
    private static final Path LEGACY_JOB_STATUS_PATH = new Path("/tmp/imap-wal-legacy-job-status/");
    private static final Path UNKNOWN_CLASS_NAME_PATH =
            new Path("/tmp/imap-wal-unknown-class-name/");
    private static final Serializer SERIALIZER = new ProtoStuffSerializer();

    @BeforeAll
    public static void init() throws IOException {
        Configuration conf = new Configuration();
        conf.set("fs.defaultFS", "file:///");
        conf.set("fs.hdfs.impl", "org.apache.hadoop.fs.LocalFileSystem");
        FS = FileSystem.getLocal(conf);
    }

    @BeforeEach
    void cleanWalDirectory() throws IOException {
        FS.delete(PARENT_PATH, true);
    }

    @Test
    public void testWriterAndReader() throws Exception {
        WALWriter writer = new WALWriter(FS, FileConfiguration.HDFS, PARENT_PATH, SERIALIZER);
        IMapFileData data;
        boolean isDelete;
        for (int i = 0; i < 1024; i++) {
            data =
                    IMapFileData.builder()
                            .key(SERIALIZER.serialize("key" + i))
                            .keyClassName(String.class.getName())
                            .value(SERIALIZER.serialize("value" + i))
                            .valueClassName(Integer.class.getName())
                            .timestamp(System.nanoTime())
                            .build();
            if (i % 2 == 0) {
                isDelete = true;
                data.setKey(SERIALIZER.serialize(i));
                data.setKeyClassName(Integer.class.getName());
            } else {
                isDelete = false;
            }
            data.setDeleted(isDelete);

            writer.write(data);
        }
        // update key 511
        data =
                IMapFileData.builder()
                        .key(SERIALIZER.serialize("key" + 511))
                        .keyClassName(String.class.getName())
                        .value(SERIALIZER.serialize("Kristen"))
                        .valueClassName(String.class.getName())
                        .deleted(false)
                        .timestamp(System.nanoTime())
                        .build();
        writer.write(data);
        // delete key 519
        data =
                IMapFileData.builder()
                        .key(SERIALIZER.serialize("key" + 519))
                        .keyClassName(String.class.getName())
                        .deleted(true)
                        .timestamp(System.nanoTime())
                        .build();

        writer.write(data);
        writer.close();
        await().atMost(10, java.util.concurrent.TimeUnit.SECONDS).await();

        WALReader reader = new WALReader(FS, FileConfiguration.HDFS, new ProtoStuffSerializer());
        Map<Object, Object> result = reader.loadAllData(PARENT_PATH, new HashSet<>());
        Assertions.assertEquals("Kristen", result.get("key511"));
        Assertions.assertEquals(511, result.size());
        Assertions.assertNull(result.get("key519"));
    }

    @Test
    void shouldChooseLatestMutationsAcrossUnsortedFiles() throws IOException {
        Path path = new Path(PARENT_PATH, "unsorted");
        writeWalFile(
                new Path(path, "region-a/older-wal.txt"),
                mutation("updated", "old", 10, false),
                mutation("deleted", "old", 10, false));
        writeWalFile(
                new Path(path, "region-b/newer-wal.txt"),
                mutation("updated", "new", 20, false),
                mutation("deleted", null, 20, true));

        WALReader reader = new WALReader(FS, FileConfiguration.HDFS, SERIALIZER);
        Map<Object, Object> result = reader.loadAllData(path, Collections.emptySet());
        Set<Object> keys = reader.loadAllKeys(path);

        Assertions.assertEquals(Collections.singletonMap("updated", "new"), result);
        Assertions.assertEquals(Collections.singleton("updated"), keys);
    }

    @Test
    void shouldRetainOnlyRequestedKeysWhileScanning() throws IOException {
        Path path = new Path(PARENT_PATH, "selective");
        writeWalFile(
                new Path(path, "region/selective-wal.txt"),
                mutation("key-a", "value-a", 10, false),
                mutation("key-b", "value-b", 20, false),
                mutation("key-c", "value-c", 30, false));

        WALReader reader = new WALReader(FS, FileConfiguration.HDFS, SERIALIZER);
        Map<Object, Object> result =
                reader.loadAllData(path, new HashSet<>(Arrays.asList("key-a", "missing")));

        Assertions.assertEquals(Collections.singletonMap("key-a", "value-a"), result);
    }

    @Test
    void shouldIgnoreIncompleteTrailingRecord() throws IOException {
        Path path = new Path(PARENT_PATH, "partial");
        Path file = new Path(path, "region/partial-wal.txt");
        FS.mkdirs(file.getParent());
        byte[] complete = wrapped(mutation("complete", "value", 10, false));
        byte[] incomplete = wrapped(mutation("partial", "ignored", 20, false));
        try (FSDataOutputStream output = FS.create(file, true)) {
            output.write(complete);
            output.write(incomplete, 0, WALDataUtils.WAL_DATA_METADATA_LENGTH + 3);
        }

        WALReader reader = new WALReader(FS, FileConfiguration.HDFS, SERIALIZER);

        Assertions.assertEquals(
                Collections.singletonMap("complete", "value"),
                reader.loadAllData(path, Collections.emptySet()));
    }

    @Test
    void shouldSkipExpiredEntriesAndReturnExpirationTimes() throws IOException {
        Path path = new Path(PARENT_PATH, "expiration");
        long now = System.currentTimeMillis();
        long liveExpirationTime = now + TimeUnit.MINUTES.toMillis(10);
        IMapFileData expired = mutation("expired", "value-a", 10, false);
        expired.setExpirationTime(now - 1);
        IMapFileData live = mutation("live", "value-b", 10, false);
        live.setExpirationTime(liveExpirationTime);
        // Records written before the expiration time was stored have none.
        IMapFileData neverExpiring = mutation("never-expiring", "value-c", 10, false);
        writeWalFile(new Path(path, "region/expiration-wal.txt"), expired, live, neverExpiring);

        WALReader reader = new WALReader(FS, FileConfiguration.HDFS, SERIALIZER);

        Assertions.assertEquals(
                new HashSet<>(Arrays.asList("live", "never-expiring")), reader.loadAllKeys(path));
        Map<Object, Object> expectedData = new HashMap<>();
        expectedData.put("live", "value-b");
        expectedData.put("never-expiring", "value-c");
        Assertions.assertEquals(expectedData, reader.loadAllData(path, Collections.emptySet()));
        Map<Object, ExpirableValue> expectedDataWithExpirationTime = new HashMap<>();
        expectedDataWithExpirationTime.put(
                "live", new ExpirableValue("value-b", liveExpirationTime));
        expectedDataWithExpirationTime.put("never-expiring", new ExpirableValue("value-c"));
        Assertions.assertEquals(
                expectedDataWithExpirationTime,
                reader.loadAllDataWithExpirationTime(path, Collections.emptySet()));
    }

    @Test
    void shouldNotFallBackToOlderValueWhenLatestValueExpired() throws IOException {
        Path path = new Path(PARENT_PATH, "latest-expired");
        IMapFileData expired = mutation("key", "new", 20, false);
        expired.setExpirationTime(System.currentTimeMillis() - 1);
        writeWalFile(
                new Path(path, "region/latest-expired-wal.txt"),
                mutation("key", "old", 10, false),
                expired);

        WALReader reader = new WALReader(FS, FileConfiguration.HDFS, SERIALIZER);

        Assertions.assertEquals(
                Collections.emptyMap(), reader.loadAllData(path, Collections.emptySet()));
        Assertions.assertEquals(Collections.emptySet(), reader.loadAllKeys(path));
    }

    @Test
    void shouldLoadRecordsWrittenBeforeExpirationTimeWasStored() throws IOException {
        Path path = new Path(PARENT_PATH, "pre-expiration-time");
        Path file = new Path(path, "region/pre-expiration-time-wal.txt");
        FS.mkdirs(file.getParent());
        try (FSDataOutputStream output = FS.create(file, true)) {
            output.write(
                    WALDataUtils.wrapperBytes(
                            SERIALIZER.serialize(preExpirationTimeRecord("key", "value", 10))));
        }

        WALReader reader = new WALReader(FS, FileConfiguration.HDFS, SERIALIZER);

        Assertions.assertEquals(
                Collections.singletonMap("key", new ExpirableValue("value")),
                reader.loadAllDataWithExpirationTime(path, Collections.emptySet()));
    }

    @Test
    void shouldWriteRecordsWithoutExpirationTimeInThePreviousFormat() throws IOException {
        Assertions.assertArrayEquals(
                SERIALIZER.serialize(preExpirationTimeRecord("key", "value", 10)),
                SERIALIZER.serialize(mutation("key", "value", 10, false)));
    }

    @Test
    void shouldKeepRecordsWithExpirationTimeReadableByPreviousReleases() throws IOException {
        IMapFileData record = mutation("key", "value", 10, false);
        record.setExpirationTime(1_000L);

        PreExpirationTimeIMapFileData read =
                SERIALIZER.deserialize(
                        SERIALIZER.serialize(record), PreExpirationTimeIMapFileData.class);

        Assertions.assertFalse(read.deleted);
        Assertions.assertArrayEquals(record.getKey(), read.key);
        Assertions.assertEquals(record.getKeyClassName(), read.keyClassName);
        Assertions.assertArrayEquals(record.getValue(), read.value);
        Assertions.assertEquals(record.getValueClassName(), read.valueClassName);
        Assertions.assertEquals(record.getTimestamp(), read.timestamp);
    }

    @Test
    void shouldCompactRawMutationsWithoutResurrectingOtherRegionValues() throws IOException {
        Path root = new Path(PARENT_PATH, "compaction-metadata");
        Path scope = new Path(root, "region-b");
        HdfsCompactionStorage storage = new HdfsCompactionStorage(FS, SERIALIZER);
        storage.initialize(scope);
        writeWalFile(
                new Path(root, "region-a/legacy-wal.txt"),
                mutation("deleted", "old-region-value", 5, false),
                mutation("expired", "old-region-value", 5, false));
        Path first = new Path(scope, "segment-1-wal.txt");
        Path second = new Path(scope, "segment-2-wal.txt");
        writeWalFile(
                first,
                mutation("updated", "old", 10, false),
                mutation("deleted", "old", 10, false),
                mutation("expired", "old", 10, false),
                mutation("expiring", "old", 10, false));
        IMapFileData updated = mutation("updated", "new", 20, false);
        IMapFileData deleted = mutation("deleted", null, 20, true);
        IMapFileData expired = mutation("expired", "expired-payload", 20, false);
        expired.setExpirationTime(System.currentTimeMillis() - 1);
        IMapFileData expiring = mutation("expiring", "live-payload", 20, false);
        expiring.setExpirationTime(System.currentTimeMillis() + TimeUnit.HOURS.toMillis(1));
        writeWalFile(second, updated, deleted, expired, expiring);
        WALReader reader = new WALReader(FS, FileConfiguration.HDFS, SERIALIZER);
        Map<Object, ExpirableValue> before =
                reader.loadAllDataWithExpirationTime(root, Collections.emptySet());
        String previousToken =
                HdfsCompactionStorage.readToken(
                        FS, new Path(scope, HdfsCompactionStorage.CURRENT_FILE));

        Path snapshot =
                new WALCompactor()
                        .compact(new CompactionPlan(Arrays.asList(first, second), scope), storage);

        Map<String, IMapFileData> compacted = readRawMutationMap(snapshot);
        Assertions.assertEquals(4, compacted.size());
        for (IMapFileData expected : Arrays.asList(updated, deleted, expired, expiring)) {
            String key = SERIALIZER.deserialize(expected.getKey(), String.class);
            Assertions.assertArrayEquals(
                    SERIALIZER.serialize(expected), SERIALIZER.serialize(compacted.get(key)));
        }
        Assertions.assertNotEquals(
                previousToken,
                HdfsCompactionStorage.readToken(
                        FS, new Path(scope, HdfsCompactionStorage.CURRENT_FILE)));
        // A crash after publication may leave both inputs, or only one of them, alongside the
        // snapshot.
        Assertions.assertEquals(
                before, reader.loadAllDataWithExpirationTime(root, Collections.emptySet()));
        storage.delete(first);
        Assertions.assertEquals(
                before, reader.loadAllDataWithExpirationTime(root, Collections.emptySet()));
        storage.delete(second);
        Assertions.assertEquals(
                before, reader.loadAllDataWithExpirationTime(root, Collections.emptySet()));
        Assertions.assertEquals(
                new HashSet<>(Arrays.asList("updated", "expiring")), reader.loadAllKeys(root));
        Assertions.assertTrue(FS.exists(new Path(root, "region-a/legacy-wal.txt")));
    }

    @Test
    void shouldRotateCompleteSegmentsAndCompactWithoutTouchingActiveTail() throws IOException {
        Path root = new Path(PARENT_PATH, "rotating-writer");
        Path scope = new Path(root, "region");
        HdfsCompactionStorage storage = new HdfsCompactionStorage(FS, SERIALIZER);
        storage.initialize(scope);
        RegionCompactionPlanner planner = new RegionCompactionPlanner(scope);
        IMapFileData older = mutation("key", "old", 10, false);
        IMapFileData latest = mutation("key", "new", 20, false);
        long segmentSize = wrapped(older).length + wrapped(latest).length;
        try (SegmentedHdfsWriter writer = new SegmentedHdfsWriter(segmentSize, planner)) {
            writer.initialize(FS, scope, SERIALIZER);
            writer.write(older);
            Assertions.assertFalse(
                    planner.plan().isPresent(), "an open segment must never be selected");
            writer.write(latest);
            CompactionPlan plan = planner.plan().get();
            Assertions.assertEquals(1, plan.getInputs().size());
            writer.write(mutation("tail", "active", 30, false));
            Path activeTail = new Path(scope, "segment-00000000000000000002-wal.txt");
            Assertions.assertTrue(FS.exists(activeTail));
            Assertions.assertFalse(plan.getInputs().contains(activeTail));

            Path snapshot = new WALCompactor().compact(plan, storage);
            planner.committed(plan, snapshot);
            for (Path input : plan.getInputs()) {
                storage.delete(input);
            }

            Assertions.assertFalse(planner.plan().isPresent());
            Assertions.assertTrue(FS.exists(activeTail));
            Assertions.assertArrayEquals(
                    SERIALIZER.serialize(latest),
                    SERIALIZER.serialize(readRawMutationMap(snapshot).get("key")));
            writer.write(mutation("tail", "still-writable", 40, false));
            Map<Object, Object> expected = new HashMap<>();
            expected.put("key", "new");
            expected.put("tail", "still-writable");
            WALReader reader = new WALReader(FS, FileConfiguration.HDFS, SERIALIZER);
            Assertions.assertEquals(expected, reader.loadAllData(root, Collections.emptySet()));
        }
    }

    @Test
    void shouldResumeWritesAfterFailedSealWithoutCompactingAcrossTheFailedSegment()
            throws IOException {
        Path root = new Path(PARENT_PATH, "failed-seal");
        Path scope = new Path(root, "region");
        RegionCompactionPlanner planner = new RegionCompactionPlanner(scope);
        HdfsCompactionStorage storage = new HdfsCompactionStorage(FS, SERIALIZER);
        storage.initialize(scope);
        AtomicBoolean failClose = new AtomicBoolean(true);
        FileSystem failingFileSystem =
                new FilterFileSystem(FS) {
                    @Override
                    public FSDataOutputStream create(Path path) throws IOException {
                        return new FSDataOutputStream(super.create(path), null) {
                            @Override
                            public void close() throws IOException {
                                super.close();
                                if (failClose.compareAndSet(true, false)) {
                                    throw new IOException("close failed after closing the stream");
                                }
                            }
                        };
                    }
                };

        try (SegmentedHdfsWriter writer = new SegmentedHdfsWriter(1, planner)) {
            writer.initialize(failingFileSystem, scope, SERIALIZER);
            IOException failure =
                    Assertions.assertThrows(
                            IOException.class,
                            () -> writer.write(mutation("synced", "before-close", 10, false)));
            Assertions.assertTrue(failure.getMessage().contains("Cannot seal IMap WAL segment"));
            writer.write(mutation("following", "new-segment", 20, false));

            Assertions.assertFalse(
                    planner.plan().isPresent(),
                    "later segments must not be compacted before the uncertain failed segment");
            Assertions.assertTrue(
                    FS.exists(new Path(scope, "segment-00000000000000000001-wal.txt")));
            Assertions.assertTrue(
                    FS.exists(new Path(scope, "segment-00000000000000000002-wal.txt")));
        }

        // The first mutation completed append+sync before its close failed. It is still replayed,
        // alongside the following successful write, while the failure is surfaced to the caller.
        Map<Object, Object> expected = new HashMap<>();
        expected.put("synced", "before-close");
        expected.put("following", "new-segment");
        WALReader reader = new WALReader(FS, FileConfiguration.HDFS, SERIALIZER);
        Assertions.assertEquals(expected, reader.loadAllData(root, Collections.emptySet()));
    }

    @Test
    void shouldRetryOpeningANewSegmentAfterCreateFailure() throws IOException {
        Path scope = new Path(PARENT_PATH, "failed-create/region");
        RegionCompactionPlanner planner = new RegionCompactionPlanner(scope);
        AtomicInteger creates = new AtomicInteger();
        FileSystem failingFileSystem =
                new FilterFileSystem(FS) {
                    @Override
                    public FSDataOutputStream create(Path path) throws IOException {
                        if (creates.incrementAndGet() == 2) {
                            throw new IOException("injected create failure");
                        }
                        return super.create(path);
                    }
                };

        try (SegmentedHdfsWriter writer = new SegmentedHdfsWriter(1, planner)) {
            writer.initialize(failingFileSystem, scope, SERIALIZER);
            writer.write(mutation("first", "value", 10, false));
            IOException failure =
                    Assertions.assertThrows(
                            IOException.class,
                            () -> writer.write(mutation("not-written", "value", 20, false)));
            Assertions.assertEquals("injected create failure", failure.getMessage());
            writer.write(mutation("following", "value", 30, false));
        }

        Map<Object, Object> expected = new HashMap<>();
        expected.put("first", "value");
        expected.put("following", "value");
        WALReader reader = new WALReader(FS, FileConfiguration.HDFS, SERIALIZER);
        Assertions.assertEquals(expected, reader.loadAllData(scope, Collections.emptySet()));
    }

    @Test
    void shouldQuarantineASegmentAfterSyncFailureAndResumeWrites() throws IOException {
        Path scope = new Path(PARENT_PATH, "failed-sync/region");
        RegionCompactionPlanner planner = new RegionCompactionPlanner(scope);
        AtomicBoolean failSync = new AtomicBoolean();
        IOException syncFailure = new IOException("injected sync failure");
        FileSystem failingFileSystem =
                new FilterFileSystem(FS) {
                    @Override
                    public FSDataOutputStream create(Path path) throws IOException {
                        return new FSDataOutputStream(super.create(path), null) {
                            @Override
                            public void hsync() throws IOException {
                                if (failSync.compareAndSet(true, false)) {
                                    throw syncFailure;
                                }
                                super.hsync();
                            }
                        };
                    }
                };
        IMapFileData kept = mutation("kept", "value", 5, false);
        // One byte more than the first record: the failing write goes to the segment that already
        // holds an acknowledged record, and the longer record after it seals a segment of its own.
        long segmentSize = wrapped(kept).length + 1;

        try (SegmentedHdfsWriter writer = new SegmentedHdfsWriter(segmentSize, planner)) {
            writer.initialize(failingFileSystem, scope, SERIALIZER);
            writer.write(kept);
            failSync.set(true);
            IOException failure =
                    Assertions.assertThrows(
                            IOException.class,
                            () -> writer.write(mutation("uncertain", "value", 10, false)));
            Assertions.assertSame(syncFailure, failure.getCause());
            writer.write(mutation("following", "value", 20, false));
            Assertions.assertFalse(planner.plan().isPresent());
            Assertions.assertTrue(
                    FS.exists(new Path(scope, "segment-00000000000000000001-wal.txt")),
                    "a failed segment that holds an acknowledged record must stay for replay");
        }

        // A failed sync is not acknowledged. Its partial/durable outcome is not assumed, but it
        // must not prevent the mutations acknowledged before and after it from being recovered.
        WALReader reader = new WALReader(FS, FileConfiguration.HDFS, SERIALIZER);
        Map<Object, Object> replayed = reader.loadAllData(scope, Collections.emptySet());
        Assertions.assertEquals("value", replayed.get("kept"));
        Assertions.assertEquals("value", replayed.get("following"));
    }

    @Test
    void shouldRemoveSegmentsThatFailBeforeAnyWriteSucceeds() throws IOException {
        Path scope = new Path(PARENT_PATH, "rejected-writes/region");
        RegionCompactionPlanner planner = new RegionCompactionPlanner(scope);
        AtomicBoolean failSync = new AtomicBoolean();
        FileSystem failingFileSystem =
                new FilterFileSystem(FS) {
                    @Override
                    public FSDataOutputStream create(Path path) throws IOException {
                        return new FSDataOutputStream(super.create(path), null) {
                            @Override
                            public void hsync() throws IOException {
                                if (failSync.get()) {
                                    throw new IOException("injected sync failure");
                                }
                                super.hsync();
                            }
                        };
                    }
                };

        try (SegmentedHdfsWriter writer = new SegmentedHdfsWriter(1024 * 1024, planner)) {
            writer.initialize(failingFileSystem, scope, SERIALIZER);
            writer.write(mutation("before", "value", 10, false));
            failSync.set(true);
            for (int attempt = 0; attempt < 5; attempt++) {
                IMapFileData rejected =
                        mutation("rejected-" + attempt, "value", 20 + attempt, false);
                Assertions.assertThrows(IOException.class, () -> writer.write(rejected));
            }
            // The first rejected write hit the segment that holds an acknowledged record, which
            // stays. Each later one opened a segment of its own, and none of those is left.
            Assertions.assertTrue(
                    FS.exists(new Path(scope, "segment-00000000000000000001-wal.txt")));
            Assertions.assertEquals(
                    1,
                    Arrays.stream(FS.listStatus(scope))
                            .filter(file -> file.getPath().getName().startsWith("segment-"))
                            .count(),
                    "rejected writes must not leave one segment each");
            failSync.set(false);
            writer.write(mutation("after", "value", 30, false));
        }

        WALReader reader = new WALReader(FS, FileConfiguration.HDFS, SERIALIZER);
        Map<Object, Object> replayed = reader.loadAllData(scope, Collections.emptySet());
        Assertions.assertEquals("value", replayed.get("before"));
        Assertions.assertEquals("value", replayed.get("after"));
        // The first rejected write shares a segment with an acknowledged record, so its outcome
        // is not assumed. The others went with the segments that held nothing else.
        for (int attempt = 1; attempt < 5; attempt++) {
            Assertions.assertFalse(replayed.containsKey("rejected-" + attempt));
        }
    }

    @Test
    void shouldMergeAnExplicitInputSetAcrossRegionsWithoutResolvingPayloadClasses()
            throws IOException {
        Path root = new Path(PARENT_PATH, "cross-region-plan");
        Path first = new Path(root, "region-a/first-wal.txt");
        Path second = new Path(root, "region-b/second-wal.txt");
        Path output = new Path(root, "independent-output");
        HdfsCompactionStorage storage = new HdfsCompactionStorage(FS, SERIALIZER);
        storage.initialize(output);
        IMapFileData latest = mutation("shared", "opaque-payload", 20, false);
        latest.setValueClassName("example.UnavailablePayloadClass");
        IMapFileData separate = mutation("separate", "value", 10, false);
        writeWalFile(first, mutation("shared", "old", 10, false), separate);
        writeWalFile(second, latest);

        Path snapshot =
                new WALCompactor()
                        .compact(new CompactionPlan(Arrays.asList(first, second), output), storage);

        Assertions.assertEquals(FS.makeQualified(output), FS.makeQualified(snapshot.getParent()));
        Map<String, IMapFileData> compacted = readRawMutationMap(snapshot);
        Assertions.assertEquals(2, compacted.size());
        Assertions.assertArrayEquals(
                SERIALIZER.serialize(latest), SERIALIZER.serialize(compacted.get("shared")));
        Assertions.assertArrayEquals(
                SERIALIZER.serialize(separate), SERIALIZER.serialize(compacted.get("separate")));
        Assertions.assertTrue(FS.exists(first));
        Assertions.assertTrue(FS.exists(second));
    }

    @Test
    void shouldIgnoreAnInterruptedSnapshotTemporaryFile() throws IOException {
        Path root = new Path(PARENT_PATH, "interrupted-snapshot");
        Path scope = new Path(root, "region");
        HdfsCompactionStorage storage = new HdfsCompactionStorage(FS, SERIALIZER);
        storage.initialize(scope);
        writeWalFile(new Path(scope, "segment-1-wal.txt"), mutation("key", "value", 10, false));
        Path temporary = new Path(scope, ".snapshot-interrupted.tmp");
        byte[] incomplete = wrapped(mutation("uncommitted", "ignored", 20, false));
        try (FSDataOutputStream output = FS.create(temporary, false)) {
            output.write(incomplete, 0, WALDataUtils.WAL_DATA_METADATA_LENGTH + 3);
        }

        WALReader reader = new WALReader(FS, FileConfiguration.HDFS, SERIALIZER);

        Assertions.assertEquals(
                Collections.singletonMap("key", "value"),
                reader.loadAllData(root, Collections.emptySet()));
        Assertions.assertEquals(Collections.singleton("key"), reader.loadAllKeys(root));
        Assertions.assertTrue(FS.exists(temporary));
    }

    @Test
    void shouldKeepInputsWhenSnapshotTokenPublicationFails() throws IOException {
        Path root = new Path(PARENT_PATH, "failed-publication");
        Path scope = new Path(root, "region");
        HdfsCompactionStorage storage =
                new HdfsCompactionStorage(FS, SERIALIZER) {
                    @Override
                    protected void replaceToken(Path source, Path target) throws IOException {
                        throw new IOException("simulated token publication failure");
                    }
                };
        storage.initialize(scope);
        Path first = new Path(scope, "segment-1-wal.txt");
        Path second = new Path(scope, "segment-2-wal.txt");
        writeWalFile(first, mutation("key", "old", 10, false));
        writeWalFile(second, mutation("key", "new", 20, false));
        Path tokenPath = new Path(scope, HdfsCompactionStorage.CURRENT_FILE);
        String previousToken = HdfsCompactionStorage.readToken(FS, tokenPath);

        for (int attempt = 0; attempt < 2; attempt++) {
            IOException exception =
                    Assertions.assertThrows(
                            IOException.class,
                            () ->
                                    new WALCompactor()
                                            .compact(
                                                    new CompactionPlan(
                                                            Arrays.asList(first, second), scope),
                                                    storage));

            Assertions.assertTrue(
                    exception.getMessage().contains("simulated token publication failure"));
            Assertions.assertEquals(previousToken, HdfsCompactionStorage.readToken(FS, tokenPath));
            Assertions.assertTrue(FS.exists(first));
            Assertions.assertTrue(FS.exists(second));
            Assertions.assertTrue(
                    Arrays.stream(FS.listStatus(scope))
                            .noneMatch(file -> file.getPath().getName().contains("snapshot-")),
                    "Repeated failed attempts must not accumulate untracked snapshots");
        }
        WALReader reader = new WALReader(FS, FileConfiguration.HDFS, SERIALIZER);
        Assertions.assertEquals(
                Collections.singletonMap("key", "new"),
                reader.loadAllData(root, Collections.emptySet()));
    }

    @Test
    void shouldRejectATruncatedCompletedInputBeforePublishingSnapshot() throws IOException {
        Path scope = new Path(PARENT_PATH, "truncated-compaction-input/region");
        HdfsCompactionStorage storage = new HdfsCompactionStorage(FS, SERIALIZER);
        storage.initialize(scope);
        Path first = new Path(scope, "segment-1-wal.txt");
        Path second = new Path(scope, "segment-2-wal.txt");
        writeWalFile(first, mutation("key", "old", 10, false));
        byte[] complete = wrapped(mutation("key", "new", 20, false));
        byte[] incomplete = wrapped(mutation("missing", "ignored", 30, false));
        try (FSDataOutputStream output = FS.create(second, false)) {
            output.write(complete);
            output.write(incomplete, 0, WALDataUtils.WAL_DATA_METADATA_LENGTH + 3);
        }
        Path tokenPath = new Path(scope, HdfsCompactionStorage.CURRENT_FILE);
        String previousToken = HdfsCompactionStorage.readToken(FS, tokenPath);

        IOException exception =
                Assertions.assertThrows(
                        IOException.class,
                        () ->
                                new WALCompactor()
                                        .compact(
                                                new CompactionPlan(
                                                        Arrays.asList(first, second), scope),
                                                storage));

        Assertions.assertTrue(exception.getMessage().contains("Incomplete sealed WAL"));
        Assertions.assertEquals(previousToken, HdfsCompactionStorage.readToken(FS, tokenPath));
        Assertions.assertTrue(FS.exists(first));
        Assertions.assertTrue(FS.exists(second));
        Assertions.assertTrue(
                Arrays.stream(FS.listStatus(scope))
                        .noneMatch(
                                file ->
                                        file.getPath()
                                                .getName()
                                                .startsWith(
                                                        HdfsCompactionStorage.SNAPSHOT_PREFIX)));
    }

    @Test
    void shouldDeferCompactionAtTheKeyBudgetWithoutDroppingExpiredOrDeletedMutations()
            throws IOException {
        Path scope = new Path(PARENT_PATH, "compaction-key-budget/region");
        HdfsCompactionStorage storage = new HdfsCompactionStorage(FS, SERIALIZER);
        storage.initialize(scope);
        Path input = new Path(scope, "segment-1-wal.txt");
        IMapFileData expired = mutation("expired", "value", 20, false);
        expired.setExpirationTime(1L);
        writeWalFile(input, mutation("deleted", null, 10, true), expired);
        Path token = new Path(scope, HdfsCompactionStorage.CURRENT_FILE);
        String beforeToken = HdfsCompactionStorage.readToken(FS, token);

        CompactionDeferredException exception =
                Assertions.assertThrows(
                        CompactionDeferredException.class,
                        () ->
                                new WALCompactor()
                                        .compact(
                                                new CompactionPlan(
                                                        Collections.singletonList(input), scope),
                                                storage,
                                                8192,
                                                1,
                                                () -> false));

        Assertions.assertTrue(exception.getMessage().contains("compaction.max-keys=1"));
        Assertions.assertTrue(FS.exists(input));
        Assertions.assertEquals(beforeToken, HdfsCompactionStorage.readToken(FS, token));
        Assertions.assertEquals(2, FS.listStatus(scope).length);
    }

    @Test
    void shouldKeepSealingAndReplayingAfterADeferredRegionPauses() throws IOException {
        Path root = new Path(PARENT_PATH, "deferred-region");
        Path scope = new Path(root, "region");
        HdfsCompactionStorage storage = new HdfsCompactionStorage(FS, SERIALIZER);
        storage.initialize(scope);
        RegionCompactionPlanner planner = new RegionCompactionPlanner(scope);
        try (SegmentedHdfsWriter writer = new SegmentedHdfsWriter(1, planner)) {
            writer.initialize(FS, scope, SERIALIZER);
            writer.write(mutation("first", "old", 10, false));
            writer.write(mutation("second", "kept", 20, false));
            CompactionPlan plan = planner.plan().get();
            Assertions.assertEquals(2, plan.getInputs().size());
            // Two distinct keys exceed a key limit of one, whatever is sealed afterwards.
            Assertions.assertThrows(
                    CompactionDeferredException.class,
                    () -> new WALCompactor().compact(plan, storage, 8192, 1, () -> false));
            planner.deferred(plan);

            writer.write(mutation("first", "new", 30, false));
            writer.write(mutation("third", "added", 40, false));
            Assertions.assertFalse(
                    planner.plan().isPresent(),
                    "a paused region must not select the segments sealed after the deferral");
            for (int index = 1; index <= 4; index++) {
                Assertions.assertTrue(
                        FS.exists(new Path(scope, String.format("segment-%020d-wal.txt", index))));
            }
        }

        Map<Object, Object> expected = new HashMap<>();
        expected.put("first", "new");
        expected.put("second", "kept");
        expected.put("third", "added");
        WALReader reader = new WALReader(FS, FileConfiguration.HDFS, SERIALIZER);
        Assertions.assertEquals(expected, reader.loadAllData(root, Collections.emptySet()));
    }

    @Test
    void shouldBoundRetainedBytesWithoutChargingEveryHotKeyUpdate() throws IOException {
        Path scope = new Path(PARENT_PATH, "compaction-byte-budget/region");
        HdfsCompactionStorage storage = new HdfsCompactionStorage(FS, SERIALIZER);
        storage.initialize(scope);
        Path input = new Path(scope, "segment-1-wal.txt");
        IMapFileData[] history = new IMapFileData[100];
        for (int i = 0; i < history.length; i++) {
            history[i] = mutation("hot", "value-" + i, i + 1, false);
        }
        writeWalFile(input, history);
        Assertions.assertTrue(FS.getFileStatus(input).getLen() > 1024);

        Path snapshot =
                new WALCompactor()
                        .compact(
                                new CompactionPlan(Collections.singletonList(input), scope),
                                storage,
                                1024,
                                1,
                                () -> false);

        Assertions.assertArrayEquals(
                SERIALIZER.serialize(history[history.length - 1]),
                SERIALIZER.serialize(readRawMutationMap(snapshot).get("hot")));

        Path oversized = new Path(scope, "segment-2-wal.txt");
        char[] payload = new char[2048];
        Arrays.fill(payload, 'x');
        writeWalFile(oversized, mutation("hot", new String(payload), 101, false));
        Path token = new Path(scope, HdfsCompactionStorage.CURRENT_FILE);
        String beforeToken = HdfsCompactionStorage.readToken(FS, token);

        CompactionDeferredException exception =
                Assertions.assertThrows(
                        CompactionDeferredException.class,
                        () ->
                                new WALCompactor()
                                        .compact(
                                                new CompactionPlan(
                                                        Arrays.asList(snapshot, oversized), scope),
                                                storage,
                                                1024,
                                                1,
                                                () -> false));

        Assertions.assertTrue(exception.getMessage().contains("compaction.max-memory-bytes=1024"));
        Assertions.assertEquals(beforeToken, HdfsCompactionStorage.readToken(FS, token));
        Assertions.assertTrue(FS.exists(snapshot));
        Assertions.assertTrue(FS.exists(oversized));
    }

    @Test
    void shouldRejectOversizedCompactionFramesBeforeDeserializingThem() throws IOException {
        Path input = new Path(PARENT_PATH, "compaction-frame-budget/segment-1-wal.txt");
        char[] payload = new char[2048];
        Arrays.fill(payload, 'x');
        writeWalFile(input, mutation("key", new String(payload), 1, false));
        Serializer unreadable =
                new Serializer() {
                    @Override
                    public <T> byte[] serialize(T obj) {
                        throw new AssertionError("serialization must not be called");
                    }

                    @Override
                    public <T> T deserialize(byte[] data, Class<T> clazz) {
                        throw new AssertionError("oversized frames must not be deserialized");
                    }
                };
        HdfsCompactionStorage storage = new HdfsCompactionStorage(FS, unreadable, 128);

        CompactionDeferredException exception =
                Assertions.assertThrows(
                        CompactionDeferredException.class,
                        () -> storage.read(input, ignored -> {}));

        Assertions.assertTrue(exception.getMessage().contains("serialized record"));
        Assertions.assertTrue(FS.exists(input));
        DefaultReader replay = new DefaultReader();
        replay.initialize(FS, SERIALIZER);
        Assertions.assertEquals(1, replay.readAllData(input).size());
    }

    @Test
    void shouldCancelCompactionBetweenReadingAndPublication() throws IOException {
        Path scope = new Path(PARENT_PATH, "compaction-cancellation/region");
        AtomicBoolean cancelled = new AtomicBoolean();
        AtomicBoolean published = new AtomicBoolean();
        HdfsCompactionStorage storage =
                new HdfsCompactionStorage(FS, SERIALIZER) {
                    @Override
                    public void read(Path input, RecordConsumer<IMapFileData> consumer)
                            throws IOException {
                        super.read(input, consumer);
                        cancelled.set(true);
                    }

                    @Override
                    public Path publish(CompactionPlan plan, Collection<IMapFileData> mutations)
                            throws IOException {
                        published.set(true);
                        return super.publish(plan, mutations);
                    }
                };
        storage.initialize(scope);
        Path input = new Path(scope, "segment-1-wal.txt");
        writeWalFile(input, mutation("key", "value", 1, false));
        Path token = new Path(scope, HdfsCompactionStorage.CURRENT_FILE);
        String beforeToken = HdfsCompactionStorage.readToken(FS, token);

        Assertions.assertThrows(
                InterruptedIOException.class,
                () ->
                        new WALCompactor()
                                .compact(
                                        new CompactionPlan(Collections.singletonList(input), scope),
                                        storage,
                                        8192,
                                        100,
                                        cancelled::get));

        Assertions.assertFalse(published.get());
        Assertions.assertEquals(beforeToken, HdfsCompactionStorage.readToken(FS, token));
        Assertions.assertTrue(FS.exists(input));
    }

    @Test
    void shouldCompactEqualMutationsWithDifferentExpirationTimesWithoutChangingReplay()
            throws IOException {
        Path root = new Path(PARENT_PATH, "equal-mutations");
        Path earlierRegion = new Path(root, "a-region");
        Path scope = new Path(root, "m-region");
        Path laterRegion = new Path(root, "z-region");
        HdfsCompactionStorage storage = new HdfsCompactionStorage(FS, SERIALIZER);
        storage.initialize(scope);
        long hour = TimeUnit.HOURS.toMillis(1);
        long now = System.currentTimeMillis();
        Path first = new Path(scope, "segment-00000000000000000001-wal.txt");
        Path second = new Path(scope, "segment-00000000000000000002-wal.txt");
        Path third = new Path(scope, "segment-00000000000000000003-wal.txt");
        // The records of one key have the same value and timestamp, so compareTo sees no
        // difference between them. Replay keeps the one it reads first: regions in the order
        // they are listed, and the files of a compaction region in name order. Each key is named
        // after the place of the record that the compacted prefix competes with.
        writeWalFile(
                new Path(earlierRegion, "wal.txt"), expiring("earlier-region", now + 2 * hour));
        writeWalFile(
                first,
                mutation("same-prefix", "same-value", 10, false),
                expiring("earlier-region", now + hour));
        writeWalFile(
                second,
                expiring("same-prefix", now + hour),
                expiring("later-region", now + hour),
                expiring("later-segment", now + hour));
        writeWalFile(third, expiring("later-segment", now + 4 * hour));
        writeWalFile(new Path(laterRegion, "wal.txt"), expiring("later-region", now + 3 * hour));
        Map<Object, ExpirableValue> expected = new HashMap<>();
        expected.put("same-prefix", new ExpirableValue("same-value"));
        expected.put("earlier-region", new ExpirableValue("same-value", now + 2 * hour));
        expected.put("later-region", new ExpirableValue("same-value", now + hour));
        expected.put("later-segment", new ExpirableValue("same-value", now + hour));
        WALReader reader = new WALReader(listingInNameOrder(), FileConfiguration.HDFS, SERIALIZER);
        Assertions.assertEquals(
                expected, reader.loadAllDataWithExpirationTime(root, Collections.emptySet()));

        Path snapshot =
                new WALCompactor()
                        .compact(new CompactionPlan(Arrays.asList(first, second), scope), storage);

        Assertions.assertNull(readRawMutationMap(snapshot).get("same-prefix").getExpirationTime());
        // Replay selects the same records while the replaced inputs remain and after they go.
        Assertions.assertEquals(
                expected, reader.loadAllDataWithExpirationTime(root, Collections.emptySet()));
        storage.delete(first);
        storage.delete(second);
        Assertions.assertEquals(
                expected, reader.loadAllDataWithExpirationTime(root, Collections.emptySet()));
    }

    @Test
    void shouldRetryWhenCompactionCommitsAfterInventoryWithoutDeletingInputs() throws IOException {
        Path root = new Path(PARENT_PATH, "concurrent-publication");
        Path scope = new Path(root, "region");
        HdfsCompactionStorage storage = new HdfsCompactionStorage(FS, SERIALIZER);
        storage.initialize(scope);
        Path first = new Path(scope, "segment-1-wal.txt");
        Path second = new Path(scope, "segment-2-wal.txt");
        writeWalFile(first, mutation("key", "old", 10, false));
        writeWalFile(second, mutation("key", "new", 20, false));
        AtomicBoolean commitOnce = new AtomicBoolean();
        AtomicInteger firstInputReads = new AtomicInteger();
        FileSystem racingFileSystem =
                new FilterFileSystem(FS) {
                    @Override
                    public FSDataInputStream open(Path file, int bufferSize) throws IOException {
                        if (file.equals(FS.makeQualified(first))) {
                            firstInputReads.incrementAndGet();
                            if (commitOnce.compareAndSet(false, true)) {
                                new WALCompactor()
                                        .compact(
                                                new CompactionPlan(
                                                        Arrays.asList(first, second), scope),
                                                storage);
                            }
                        }
                        return super.open(file, bufferSize);
                    }
                };
        WALReader reader = new WALReader(racingFileSystem, FileConfiguration.HDFS, SERIALIZER);

        Assertions.assertEquals(
                Collections.singletonMap("key", "new"),
                reader.loadAllData(root, Collections.emptySet()));
        Assertions.assertTrue(commitOnce.get());
        Assertions.assertEquals(
                2, firstInputReads.get(), "the changed token must force a fresh scan");
        Assertions.assertTrue(FS.exists(first));
        Assertions.assertTrue(FS.exists(second));
    }

    @Test
    void shouldRetryWhenListedInputsDisappearDuringCompaction() throws IOException {
        Path root = new Path(PARENT_PATH, "concurrent-retirement");
        Path scope = new Path(root, "region");
        HdfsCompactionStorage storage = new HdfsCompactionStorage(FS, SERIALIZER);
        storage.initialize(scope);
        Path first = new Path(scope, "segment-1-wal.txt");
        Path second = new Path(scope, "segment-2-wal.txt");
        writeWalFile(first, mutation("key", "old", 10, false));
        writeWalFile(second, mutation("key", "new", 20, false));
        AtomicBoolean compactOnce = new AtomicBoolean();
        FileSystem racingFileSystem =
                new FilterFileSystem(FS) {
                    @Override
                    public FSDataInputStream open(Path file, int bufferSize) throws IOException {
                        if (file.equals(FS.makeQualified(first))
                                && compactOnce.compareAndSet(false, true)) {
                            new WALCompactor()
                                    .compact(
                                            new CompactionPlan(Arrays.asList(first, second), scope),
                                            storage);
                            storage.delete(first);
                            storage.delete(second);
                        }
                        return super.open(file, bufferSize);
                    }
                };
        WALReader reader = new WALReader(racingFileSystem, FileConfiguration.HDFS, SERIALIZER);

        Assertions.assertEquals(
                Collections.singletonMap("key", "new"),
                reader.loadAllData(root, Collections.emptySet()));
        Assertions.assertTrue(compactOnce.get());
        Assertions.assertFalse(FS.exists(first));
        Assertions.assertFalse(FS.exists(second));
    }

    @Test
    void shouldRetryWhenPagedInventoryMissesBothRetiredInputsAndTheirSnapshot() throws IOException {
        Path root = new Path(PARENT_PATH, "concurrent-paged-inventory");
        Path scope = new Path(root, "region");
        HdfsCompactionStorage storage = new HdfsCompactionStorage(FS, SERIALIZER);
        storage.initialize(scope);
        Path first = new Path(scope, "segment-1-wal.txt");
        Path second = new Path(scope, "segment-2-wal.txt");
        Path tail = new Path(scope, "segment-3-wal.txt");
        writeWalFile(first, mutation("compacted", "old", 10, false));
        writeWalFile(second, mutation("compacted", "new", 20, false));
        writeWalFile(tail, mutation("tail", "still-active", 30, false));
        Set<Path> retiredInputs =
                new HashSet<>(Arrays.asList(FS.makeQualified(first), FS.makeQualified(second)));
        // Replay lists the region twice: once when the listing of the namespace reaches it and
        // once, after reading the token, by itself.
        AtomicInteger inventories = new AtomicInteger();
        FileSystem racingFileSystem =
                new FilterFileSystem(FS) {
                    @Override
                    public RemoteIterator<FileStatus> listStatusIterator(Path path)
                            throws IOException {
                        RemoteIterator<FileStatus> original = super.listStatusIterator(path);
                        if (!path.equals(FS.makeQualified(scope))
                                || inventories.incrementAndGet() != 2) {
                            return original;
                        }
                        List<FileStatus> staleInventory = new ArrayList<>();
                        while (original.hasNext()) {
                            FileStatus file = original.next();
                            if (!retiredInputs.contains(file.getPath())) {
                                staleInventory.add(file);
                            }
                        }
                        // The new snapshot falls behind a paged listing's cursor; the inputs
                        // disappear before its remaining pages, so neither representation is
                        // listed.
                        new WALCompactor()
                                .compact(
                                        new CompactionPlan(Arrays.asList(first, second), scope),
                                        storage);
                        storage.delete(first);
                        storage.delete(second);
                        return remoteIterator(staleInventory);
                    }
                };
        WALReader reader = new WALReader(racingFileSystem, FileConfiguration.HDFS, SERIALIZER);
        Map<Object, Object> expected = new HashMap<>();
        expected.put("compacted", "new");
        expected.put("tail", "still-active");

        Assertions.assertEquals(expected, reader.loadAllData(root, Collections.emptySet()));
        Assertions.assertTrue(
                inventories.get() >= 4, "replay must discard the incomplete inventory");
        Assertions.assertFalse(FS.exists(first));
        Assertions.assertFalse(FS.exists(second));
        Assertions.assertTrue(FS.exists(tail));
    }

    @Test
    void shouldDiscoverATokenOmittedByTheInitialScopeInventory() throws IOException {
        Path root = new Path(PARENT_PATH, "omitted-new-scope-token");
        Path scope = new Path(root, "region");
        HdfsCompactionStorage storage = new HdfsCompactionStorage(FS, SERIALIZER);
        storage.initialize(scope);
        Path first = new Path(scope, "segment-1-wal.txt");
        Path second = new Path(scope, "segment-2-wal.txt");
        Path tail = new Path(scope, "segment-3-wal.txt");
        writeWalFile(first, mutation("compacted", "old", 10, false));
        writeWalFile(second, mutation("compacted", "new", 20, false));
        writeWalFile(tail, mutation("tail", "still-active", 30, false));
        Set<Path> retiredInputs =
                new HashSet<>(Arrays.asList(FS.makeQualified(first), FS.makeQualified(second)));
        AtomicInteger inventories = new AtomicInteger();
        AtomicInteger tokenReadsBeforeDataInventory = new AtomicInteger();
        FileSystem racingFileSystem =
                new FilterFileSystem(FS) {
                    @Override
                    public FSDataInputStream open(Path file, int bufferSize) throws IOException {
                        if (file.getName().equals(HdfsCompactionStorage.CURRENT_FILE)
                                && inventories.get() == 1) {
                            tokenReadsBeforeDataInventory.incrementAndGet();
                        }
                        return super.open(file, bufferSize);
                    }

                    @Override
                    public RemoteIterator<FileStatus> listStatusIterator(Path path)
                            throws IOException {
                        RemoteIterator<FileStatus> original = super.listStatusIterator(path);
                        if (!path.equals(FS.makeQualified(scope))) {
                            return original;
                        }
                        // The first listing of the region is the one that discovers it and the
                        // second is the region's own.
                        int inventory = inventories.incrementAndGet();
                        if (inventory > 2) {
                            return original;
                        }
                        List<FileStatus> partialInventory = new ArrayList<>();
                        while (original.hasNext()) {
                            FileStatus file = original.next();
                            if (inventory == 1
                                    && file.getPath()
                                            .getName()
                                            .equals(HdfsCompactionStorage.CURRENT_FILE)) {
                                // The token was created behind the cursor, but its segments
                                // were created later and still appear in this initial listing.
                                continue;
                            }
                            if (inventory != 2 || !retiredInputs.contains(file.getPath())) {
                                partialInventory.add(file);
                            }
                        }
                        if (inventory == 2) {
                            new WALCompactor()
                                    .compact(
                                            new CompactionPlan(Arrays.asList(first, second), scope),
                                            storage);
                            storage.delete(first);
                            storage.delete(second);
                        }
                        return remoteIterator(partialInventory);
                    }
                };
        WALReader reader = new WALReader(racingFileSystem, FileConfiguration.HDFS, SERIALIZER);
        Map<Object, Object> expected = new HashMap<>();
        expected.put("compacted", "new");
        expected.put("tail", "still-active");

        Assertions.assertEquals(expected, reader.loadAllData(root, Collections.emptySet()));
        Assertions.assertEquals(
                1,
                tokenReadsBeforeDataInventory.get(),
                "a segment path must trigger token discovery before a fresh data inventory");
        Assertions.assertTrue(
                inventories.get() >= 4, "the discovered token must detect and retry the commit");
        Assertions.assertFalse(FS.exists(first));
        Assertions.assertFalse(FS.exists(second));
        Assertions.assertTrue(FS.exists(tail));
    }

    @Test
    void shouldReplayWhileListingAndListACompactionRegionOnItsOwn() throws IOException {
        Path root = new Path(PARENT_PATH, "streamed-inventory");
        Path scope = new Path(root, "compacted");
        new HdfsCompactionStorage(FS, SERIALIZER).initialize(scope);
        writeWalFile(new Path(root, "legacy-a/wal.txt"), mutation("a", "value", 10, false));
        writeWalFile(new Path(root, "legacy-b/wal.txt"), mutation("b", "value", 10, false));
        writeWalFile(new Path(scope, "segment-1-wal.txt"), mutation("c", "value", 10, false));
        writeWalFile(new Path(scope, "segment-2-wal.txt"), mutation("d", "value", 10, false));
        AtomicInteger namespaceEntries = new AtomicInteger();
        AtomicInteger entriesBeforeFirstRead = new AtomicInteger(-1);
        AtomicInteger tokenReads = new AtomicInteger();
        Set<Path> listed = new HashSet<>();
        List<Path> regionListings = new ArrayList<>();
        FileSystem observedFileSystem =
                new FilterFileSystem(FS) {
                    @Override
                    public RemoteIterator<FileStatus> listStatusIterator(Path path)
                            throws IOException {
                        RemoteIterator<FileStatus> original = super.listStatusIterator(path);
                        if (!listed.add(FS.makeQualified(path))) {
                            regionListings.add(FS.makeQualified(path));
                            return original;
                        }
                        return new RemoteIterator<FileStatus>() {
                            @Override
                            public boolean hasNext() throws IOException {
                                return original.hasNext();
                            }

                            @Override
                            public FileStatus next() throws IOException {
                                namespaceEntries.incrementAndGet();
                                return original.next();
                            }
                        };
                    }

                    @Override
                    public FSDataInputStream open(Path file, int bufferSize) throws IOException {
                        if (file.getName().equals(HdfsCompactionStorage.CURRENT_FILE)) {
                            tokenReads.incrementAndGet();
                        } else {
                            entriesBeforeFirstRead.compareAndSet(-1, namespaceEntries.get());
                        }
                        return super.open(file, bufferSize);
                    }
                };
        WALReader reader = new WALReader(observedFileSystem, FileConfiguration.HDFS, SERIALIZER);
        Map<Object, Object> expected = new HashMap<>();
        for (String key : Arrays.asList("a", "b", "c", "d")) {
            expected.put(key, "value");
        }

        Assertions.assertEquals(expected, reader.loadAllData(root, Collections.emptySet()));
        Assertions.assertEquals(
                2,
                entriesBeforeFirstRead.get(),
                "replay must start at the first file of the first directory, before the listing"
                        + " of the namespace is complete");
        Assertions.assertEquals(
                Collections.singletonList(FS.makeQualified(scope)),
                regionListings,
                "only a compaction region is listed again, and only by itself");
        Assertions.assertEquals(
                2, tokenReads.get(), "only a compaction region is checked for a commit");
    }

    @Test
    void shouldSkipASegmentRemovedWithoutACommitDuringReplay() throws IOException {
        Path root = new Path(PARENT_PATH, "removed-unacknowledged-segment");
        Path scope = new Path(root, "region");
        new HdfsCompactionStorage(FS, SERIALIZER).initialize(scope);
        Path acknowledged = new Path(scope, "segment-1-wal.txt");
        Path unacknowledged = new Path(scope, "segment-2-wal.txt");
        writeWalFile(acknowledged, mutation("key", "value", 10, false));
        writeWalFile(unacknowledged, mutation("rejected", "value", 20, false));
        AtomicInteger acknowledgedReads = new AtomicInteger();
        FileSystem racingFileSystem =
                new FilterFileSystem(FS) {
                    @Override
                    public FSDataInputStream open(Path file, int bufferSize) throws IOException {
                        if (file.equals(FS.makeQualified(acknowledged))) {
                            acknowledgedReads.incrementAndGet();
                        } else if (file.equals(FS.makeQualified(unacknowledged))) {
                            // Its writer removes a segment whose first write failed. No commit
                            // is involved, so the token stays as it was.
                            FS.delete(unacknowledged, false);
                        }
                        return super.open(file, bufferSize);
                    }
                };
        WALReader reader = new WALReader(racingFileSystem, FileConfiguration.HDFS, SERIALIZER);

        Assertions.assertEquals(
                Collections.singletonMap("key", "value"),
                reader.loadAllData(root, Collections.emptySet()));
        Assertions.assertEquals(
                1,
                acknowledgedReads.get(),
                "a segment removed without a commit must not force a fresh scan");
        Assertions.assertFalse(FS.exists(unacknowledged));
    }

    @Test
    void shouldFailTheLoadWhenASnapshotIsPublishedDuringEveryReplayAttempt() throws IOException {
        Path root = new Path(PARENT_PATH, "publication-during-every-attempt");
        Path scope = new Path(root, "region");
        HdfsCompactionStorage storage = new HdfsCompactionStorage(FS, SERIALIZER);
        storage.initialize(scope);
        Path first = new Path(scope, "segment-1-wal.txt");
        Path second = new Path(scope, "segment-2-wal.txt");
        writeWalFile(first, mutation("key", "old", 10, false));
        writeWalFile(second, mutation("key", "new", 20, false));
        AtomicInteger inventories = new AtomicInteger();
        FileSystem racingFileSystem =
                new FilterFileSystem(FS) {
                    @Override
                    public RemoteIterator<FileStatus> listStatusIterator(Path path)
                            throws IOException {
                        RemoteIterator<FileStatus> original = super.listStatusIterator(path);
                        // Every second listing of the region is the region's own, taken after
                        // its token was read. A snapshot published right then changes the token
                        // under each attempt, as a compaction faster than the replay would.
                        if (path.equals(FS.makeQualified(scope))
                                && inventories.incrementAndGet() % 2 == 0) {
                            new WALCompactor()
                                    .compact(
                                            new CompactionPlan(Arrays.asList(first, second), scope),
                                            storage);
                        }
                        return original;
                    }
                };
        WALReader reader = new WALReader(racingFileSystem, FileConfiguration.HDFS, SERIALIZER);

        IOException failure =
                Assertions.assertThrows(
                        IOException.class, () -> reader.loadAllData(root, Collections.emptySet()));
        Assertions.assertEquals(
                2 * WALReader.REPLAY_ATTEMPTS,
                inventories.get(),
                "replay must stop after its last attempt instead of starting another");
        Assertions.assertInstanceOf(ConcurrentCompactionException.class, failure.getCause());
        Assertions.assertTrue(
                failure.getMessage().contains(CompactionConfig.INTERVAL_SECONDS.key()),
                "the failure must name the setting to change: " + failure.getMessage());
    }

    /**
     * HDFS lists a directory in name order and the local file system in no particular order. A test
     * whose result depends on the order of regions therefore sorts the listing itself.
     */
    private static FileSystem listingInNameOrder() {
        return new FilterFileSystem(FS) {
            @Override
            public RemoteIterator<FileStatus> listStatusIterator(Path path) throws IOException {
                List<FileStatus> sorted = new ArrayList<>();
                RemoteIterator<FileStatus> original = super.listStatusIterator(path);
                while (original.hasNext()) {
                    sorted.add(original.next());
                }
                sorted.sort(Comparator.comparing(file -> file.getPath().toString()));
                return remoteIterator(sorted);
            }
        };
    }

    private static RemoteIterator<FileStatus> remoteIterator(List<FileStatus> entries) {
        Iterator<FileStatus> files = entries.iterator();
        return new RemoteIterator<FileStatus>() {
            @Override
            public boolean hasNext() {
                return files.hasNext();
            }

            @Override
            public FileStatus next() {
                return files.next();
            }
        };
    }

    private static Map<String, IMapFileData> readRawMutationMap(Path snapshot) throws IOException {
        Map<String, IMapFileData> records = new HashMap<>();
        DefaultReader reader = new DefaultReader();
        reader.initialize(FS, SERIALIZER);
        reader.readCompletedFile(
                snapshot,
                mutation -> {
                    String key = SERIALIZER.deserialize(mutation.getKey(), String.class);
                    Assertions.assertNull(
                            records.put(key, mutation), "snapshot must keep one mutation per key");
                });
        return records;
    }

    private static IMapFileData mutation(String key, String value, long timestamp, boolean deleted)
            throws IOException {
        return IMapFileData.builder()
                .key(SERIALIZER.serialize(key))
                .keyClassName(String.class.getName())
                .value(deleted ? null : SERIALIZER.serialize(value))
                .valueClassName(deleted ? null : String.class.getName())
                .timestamp(timestamp)
                .deleted(deleted)
                .build();
    }

    /** Differs from every other record of the key only in its expiration time. */
    private static IMapFileData expiring(String key, long expirationTime) throws IOException {
        IMapFileData mutation = mutation(key, "same-value", 10, false);
        mutation.setExpirationTime(expirationTime);
        return mutation;
    }

    private static void writeWalFile(Path file, IMapFileData... mutations) throws IOException {
        FS.mkdirs(file.getParent());
        try (FSDataOutputStream output = FS.create(file, true)) {
            for (IMapFileData mutation : mutations) {
                output.write(wrapped(mutation));
            }
        }
    }

    private static byte[] wrapped(IMapFileData mutation) throws IOException {
        return WALDataUtils.wrapperBytes(SERIALIZER.serialize(mutation));
    }

    private static PreExpirationTimeIMapFileData preExpirationTimeRecord(
            String key, String value, long timestamp) throws IOException {
        PreExpirationTimeIMapFileData record = new PreExpirationTimeIMapFileData();
        record.key = SERIALIZER.serialize(key);
        record.keyClassName = String.class.getName();
        record.value = SERIALIZER.serialize(value);
        record.valueClassName = String.class.getName();
        record.timestamp = timestamp;
        return record;
    }

    /**
     * Field layout of {@link IMapFileData} before {@code expirationTime} was added. ProtoStuff
     * numbers fields by declaration order, so this class reads and writes the same bytes as earlier
     * releases did.
     */
    public static class PreExpirationTimeIMapFileData {
        private boolean deleted;
        private byte[] key;
        private String keyClassName;
        private byte[] value;
        private String valueClassName;
        private long timestamp;
    }

    @Test
    public void testReplayKeepsTombstoneForSameKeyAndTimestamp() throws Exception {
        String key = "deleted-key";
        long timestamp = 1000L;

        try (WALWriter writer =
                new WALWriter(
                        FS, FileConfiguration.HDFS, SAME_TIMESTAMP_TOMBSTONE_PATH, SERIALIZER)) {
            writer.write(
                    IMapFileData.builder()
                            .key(SERIALIZER.serialize(key))
                            .keyClassName(String.class.getName())
                            .value(SERIALIZER.serialize("value"))
                            .valueClassName(String.class.getName())
                            .deleted(false)
                            .timestamp(timestamp)
                            .build());
            writer.write(
                    IMapFileData.builder()
                            .key(SERIALIZER.serialize(key))
                            .keyClassName(String.class.getName())
                            .deleted(true)
                            .timestamp(timestamp)
                            .build());
        }

        WALReader reader = new WALReader(FS, FileConfiguration.HDFS, SERIALIZER);
        Map<Object, Object> data =
                reader.loadAllData(SAME_TIMESTAMP_TOMBSTONE_PATH, new HashSet<>());

        Assertions.assertFalse(data.containsKey(key));
        Assertions.assertFalse(reader.loadAllKeys(SAME_TIMESTAMP_TOMBSTONE_PATH).contains(key));
    }

    /**
     * Binds every legacy mapping target to the live engine-common class at compile time: if a
     * target class is renamed again, this test fails to compile or fails the assertion instead of
     * leaving a stale shim behind.
     */
    @Test
    public void testLegacyMappingsTargetCurrentClassNames() throws Exception {
        java.lang.reflect.Field field =
                WALReader.class.getDeclaredField("LEGACY_CLASS_NAME_MAPPINGS");
        field.setAccessible(true);
        java.util.Map<String, String> mappings = (java.util.Map<String, String>) field.get(null);

        Assertions.assertEquals(
                JobStatus.class.getName(),
                mappings.get("org.apache.seatunnel.engine.core.job.JobStatus"));
        Assertions.assertEquals(
                JobResult.class.getName(),
                mappings.get("org.apache.seatunnel.engine.core.job.JobResult"));
        Assertions.assertEquals(
                JobStatusData.class.getName(),
                mappings.get("org.apache.seatunnel.engine.core.job.JobStatusData"));
    }

    @Test
    public void testReaderLoadsJobStatusWrittenWithLegacyClassName() throws Exception {
        String key = "job-status";
        try (WALWriter writer =
                new WALWriter(FS, FileConfiguration.HDFS, LEGACY_JOB_STATUS_PATH, SERIALIZER)) {
            writer.write(
                    IMapFileData.builder()
                            .key(SERIALIZER.serialize(key))
                            .keyClassName(String.class.getName())
                            .value(SERIALIZER.serialize(JobStatus.RUNNING))
                            .valueClassName("org.apache.seatunnel.engine.core.job.JobStatus")
                            .deleted(false)
                            .timestamp(System.nanoTime())
                            .build());
        }

        WALReader reader = new WALReader(FS, FileConfiguration.HDFS, SERIALIZER);
        Map<Object, Object> data = reader.loadAllData(LEGACY_JOB_STATUS_PATH, new HashSet<>());

        Assertions.assertEquals(JobStatus.class, data.get(key).getClass());
        // ProtoStuff returns a non-canonical enum instance, so compare by value, not identity.
        Assertions.assertEquals(JobStatus.RUNNING.name(), ((JobStatus) data.get(key)).name());
    }

    @Test
    public void testReaderLoadsAllLegacyJobModelClassNames() throws Exception {
        String jobStatusKey = "legacy-job-status";
        String jobResultKey = "legacy-job-result";
        String jobStatusDataKey = "legacy-job-status-data";
        JobStatusData jobStatusData =
                new JobStatusData(1L, "legacy-job", JobStatus.FINISHED, 1L, 2L, 3L);
        JobResult jobResult = new JobResult(JobStatus.CANCELED, "legacy error");
        try (WALWriter writer =
                new WALWriter(FS, FileConfiguration.HDFS, LEGACY_JOB_STATUS_PATH, SERIALIZER)) {
            writer.write(
                    IMapFileData.builder()
                            .key(SERIALIZER.serialize(jobStatusKey))
                            .keyClassName(String.class.getName())
                            .value(SERIALIZER.serialize(JobStatus.RUNNING))
                            .valueClassName("org.apache.seatunnel.engine.core.job.JobStatus")
                            .deleted(false)
                            .timestamp(System.nanoTime())
                            .build());
            writer.write(
                    IMapFileData.builder()
                            .key(SERIALIZER.serialize(jobResultKey))
                            .keyClassName(String.class.getName())
                            .value(SERIALIZER.serialize(jobResult))
                            .valueClassName("org.apache.seatunnel.engine.core.job.JobResult")
                            .deleted(false)
                            .timestamp(System.nanoTime())
                            .build());
            writer.write(
                    IMapFileData.builder()
                            .key(SERIALIZER.serialize(jobStatusDataKey))
                            .keyClassName(String.class.getName())
                            .value(SERIALIZER.serialize(jobStatusData))
                            .valueClassName("org.apache.seatunnel.engine.core.job.JobStatusData")
                            .deleted(false)
                            .timestamp(System.nanoTime())
                            .build());
        }

        WALReader reader = new WALReader(FS, FileConfiguration.HDFS, SERIALIZER);
        Map<Object, Object> data = reader.loadAllData(LEGACY_JOB_STATUS_PATH, new HashSet<>());

        Assertions.assertEquals(
                JobStatus.RUNNING.name(), ((JobStatus) data.get(jobStatusKey)).name());

        JobResult replayedResult = (JobResult) data.get(jobResultKey);
        Assertions.assertEquals(JobResult.class, replayedResult.getClass());
        Assertions.assertEquals(JobStatus.CANCELED.name(), replayedResult.getStatus().name());
        Assertions.assertEquals("legacy error", replayedResult.getError());

        JobStatusData replayedStatusData = (JobStatusData) data.get(jobStatusDataKey);
        Assertions.assertEquals(JobStatusData.class, replayedStatusData.getClass());
        Assertions.assertEquals(jobStatusData.getJobId(), replayedStatusData.getJobId());
        Assertions.assertEquals(jobStatusData.getJobName(), replayedStatusData.getJobName());
        Assertions.assertEquals(
                jobStatusData.getJobStatus().name(), replayedStatusData.getJobStatus().name());
        Assertions.assertEquals(jobStatusData.getSubmitTime(), replayedStatusData.getSubmitTime());
        Assertions.assertEquals(jobStatusData.getStartTime(), replayedStatusData.getStartTime());
        Assertions.assertEquals(jobStatusData.getFinishTime(), replayedStatusData.getFinishTime());
    }

    /**
     * Feeds a record whose class name is neither a current class nor a legacy mapping key: the
     * failure must surface the recorded and the resolved class name so a stale or wrong mapping is
     * diagnosable from the restart error alone. A name absent from the legacy table resolves to
     * itself, so both rendered names equal the recorded one.
     */
    @Test
    public void testUnknownClassNameSurfacesInExceptionMessage() throws Exception {
        String unknownClassName = "org.apache.seatunnel.engine.core.job.NeverExistedJobStatus";
        try (WALWriter writer =
                new WALWriter(FS, FileConfiguration.HDFS, UNKNOWN_CLASS_NAME_PATH, SERIALIZER)) {
            writer.write(
                    IMapFileData.builder()
                            .key(SERIALIZER.serialize("unknown-class"))
                            .keyClassName(String.class.getName())
                            .value(SERIALIZER.serialize("value"))
                            .valueClassName(unknownClassName)
                            .deleted(false)
                            .timestamp(System.nanoTime())
                            .build());
        }

        WALReader reader = new WALReader(FS, FileConfiguration.HDFS, SERIALIZER);
        IMapStorageException exception =
                Assertions.assertThrows(
                        IMapStorageException.class,
                        () -> reader.loadAllData(UNKNOWN_CLASS_NAME_PATH, new HashSet<>()));

        Assertions.assertTrue(
                exception
                        .getMessage()
                        .contains(
                                "class name is "
                                        + unknownClassName
                                        + ", resolved class name is "
                                        + unknownClassName),
                "exception message should render the recorded and resolved class names, got: "
                        + exception.getMessage());
    }

    @AfterAll
    public static void close() throws IOException {
        FS.delete(PARENT_PATH, true);
        FS.delete(SAME_TIMESTAMP_TOMBSTONE_PATH, true);
        FS.delete(LEGACY_JOB_STATUS_PATH, true);
        FS.delete(UNKNOWN_CLASS_NAME_PATH, true);
        FS.close();
    }
}
