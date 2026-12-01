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

package org.apache.seatunnel.engine.server.persistence;

import org.apache.seatunnel.engine.common.Constant;
import org.apache.seatunnel.engine.imap.storage.api.IMapStorage;
import org.apache.seatunnel.engine.imap.storage.api.exception.IMapStorageException;
import org.apache.seatunnel.engine.imap.storage.file.common.FileConstants;
import org.apache.seatunnel.engine.imap.storage.file.common.WALReader;
import org.apache.seatunnel.engine.imap.storage.file.config.FileConfiguration;
import org.apache.seatunnel.engine.serializer.protobuf.ProtoStuffSerializer;
import org.apache.seatunnel.engine.server.common.statestore.EngineStateStoreNames;

import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.fs.FileSystem;

import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.condition.EnabledOnOs;
import org.junit.jupiter.api.condition.OS;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import com.hazelcast.config.Config;
import com.hazelcast.config.JoinConfig;
import com.hazelcast.config.MapConfig;
import com.hazelcast.config.MapStoreConfig;
import com.hazelcast.core.EntryView;
import com.hazelcast.core.Hazelcast;
import com.hazelcast.core.HazelcastInstance;
import com.hazelcast.map.EntryLoader.MetadataAwareValue;
import com.hazelcast.map.IMap;

import java.io.FileNotFoundException;
import java.io.IOException;
import java.io.UncheckedIOException;
import java.lang.reflect.Field;
import java.nio.file.Files;
import java.nio.file.NoSuchFileException;
import java.nio.file.Path;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Properties;
import java.util.concurrent.TimeUnit;
import java.util.stream.Collectors;
import java.util.stream.Stream;

import static org.awaitility.Awaitility.await;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyLong;
import static org.mockito.ArgumentMatchers.anyMap;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

/**
 * Unit tests for FileMapStore.
 *
 * <p>Covers two scenarios introduced/improved by the fix for
 * https://github.com/apache/seatunnel/issues/10883:
 *
 * <ol>
 *   <li>init() with a valid local-fs config succeeds end-to-end (SPI discovery + storage init).
 *   <li>init() with an unknown storage type throws immediately instead of silently failing.
 * </ol>
 *
 * <p>Note: HDFS/S3/OSS backends are NOT tested here because they require Hadoop uber jars and
 * remote infrastructure. Those are covered by IMapFileStorageTest. What we verify here is that the
 * SPI discovery path (FactoryUtil.discoverFactory) is wired correctly through FileMapStore, and
 * that failures surface as exceptions rather than silent no-ops.
 */
@EnabledOnOs({OS.LINUX, OS.MAC})
public class FileMapStoreTest {

    @TempDir Path tempDir;

    /** A rejected storage operation must reach Hazelcast as a failure, including batch writes. */
    @Test
    public void testRejectedStorageOperationsAreNotAcknowledged() throws Exception {
        IMapStorage storage = mock(IMapStorage.class);
        FileMapStore store = new FileMapStore();
        Field storageField = FileMapStore.class.getDeclaredField("mapStorage");
        storageField.setAccessible(true);
        storageField.set(store, storage);
        when(storage.store(any(), any(), anyLong())).thenReturn(false, true);
        when(storage.storeAllWithExpirationTime(anyMap())).thenReturn(Collections.singleton("key"));
        when(storage.deleteAll(Collections.singleton("key")))
                .thenReturn(Collections.singleton("key"));

        Assertions.assertThrows(
                IMapStorageException.class,
                () -> store.store("key", new MetadataAwareValue<>("value")));
        Assertions.assertDoesNotThrow(() -> store.store("key", new MetadataAwareValue<>("value")));
        Assertions.assertThrows(IMapStorageException.class, () -> store.delete("key"));
        Assertions.assertThrows(
                IMapStorageException.class,
                () ->
                        store.storeAll(
                                Collections.singletonMap(
                                        "key", new MetadataAwareValue<>("value"))));
        Assertions.assertThrows(
                IMapStorageException.class, () -> store.deleteAll(Collections.singleton("key")));
    }

    /**
     * Verifies that FileMapStore.init() can successfully resolve the "hdfs" factory via SPI and
     * initialize local-filesystem storage without errors.
     *
     * <p>This test fails if ServicesResourceTransformer is absent from the shade config, because
     * ServiceLoader would return no IMapStorageFactory implementations.
     */
    @Test
    public void testInitSucceedsWithLocalFileSystem() {
        FileMapStore store = new FileMapStore();
        Properties props = buildLocalFsProperties(tempDir.toString());

        Assertions.assertDoesNotThrow(
                () -> store.init(mock(HazelcastInstance.class), props, "test-map"),
                "FileMapStore.init() should succeed with local-fs config. "
                        + "If this fails with 'Could not find any factories', "
                        + "ServicesResourceTransformer is likely missing from seatunnel-starter shade config.");

        store.destroy();
    }

    /**
     * Verifies that FileMapStore.init() throws (rather than silently swallowing) when the storage
     * type is unknown.
     *
     * <p>Before the fix, Hazelcast's MapLoader lifecycle could absorb the exception and leave
     * mapStorage null, causing NullPointerException on the first store/load call with no indication
     * of the real root cause.
     */
    @Test
    public void testInitThrowsOnUnknownStorageType() {
        FileMapStore store = new FileMapStore();
        Properties props = new Properties();
        props.setProperty("type", "non-existent-storage-type");

        RuntimeException ex =
                Assertions.assertThrows(
                        RuntimeException.class,
                        () -> store.init(mock(HazelcastInstance.class), props, "test-map"),
                        "FileMapStore.init() must throw on unknown storage type instead of silently failing.");

        String msg = ex.getMessage() != null ? ex.getMessage() : "";
        Assertions.assertTrue(
                msg.contains("non-existent-storage-type")
                        || msg.contains("Could not find any factories"),
                "Exception message should identify the unknown type. Got: " + msg);
    }

    @ParameterizedTest
    @ValueSource(
            strings = {
                EngineStateStoreNames.RUNNING_JOB_METRICS,
                EngineStateStoreNames.CHECKPOINT_MONITOR
            })
    public void testAuxiliaryObservabilityMapSkipsPersistentStorageInitialization(String mapName) {
        FileMapStore store = new FileMapStore();
        Properties props = new Properties();
        props.setProperty("type", "non-existent-storage-type");

        Assertions.assertDoesNotThrow(
                () -> store.init(mock(HazelcastInstance.class), props, mapName));
        Assertions.assertEquals(Collections.emptySet(), store.loadAllKeys());
        Assertions.assertDoesNotThrow(() -> store.store("k", new MetadataAwareValue<>("v")));
        Assertions.assertDoesNotThrow(() -> store.delete("k"));

        store.destroy();
    }

    /**
     * The auxiliary observability maps match the {@code engine*} map-store config like every other
     * engine map. Verifies that they are not written to the IMap storage and so start empty after a
     * restart, while an engine state map next to them is still persisted and loaded back.
     */
    @Test
    public void testAuxiliaryObservabilityMapsAreNotPersistedAcrossRestart() {
        String clusterName = "file-map-store-auxiliary-" + System.nanoTime();
        String persistedMapName = Constant.IMAP_RUNNING_JOB_STATE;
        List<String> auxiliaryMapNames =
                Arrays.asList(
                        EngineStateStoreNames.RUNNING_JOB_METRICS,
                        EngineStateStoreNames.CHECKPOINT_MONITOR);

        HazelcastInstance writer = Hazelcast.newHazelcastInstance(hazelcastConfig(clusterName));
        try {
            writer.getMap(persistedMapName).put(1L, "persisted");
            auxiliaryMapNames.forEach(mapName -> writer.getMap(mapName).put(1L, "auxiliary"));
        } finally {
            writer.shutdown();
        }

        Path storageRoot = tempDir.resolve("test-cluster");
        Assertions.assertTrue(Files.isDirectory(storageRoot.resolve(persistedMapName)));
        auxiliaryMapNames.forEach(
                mapName ->
                        Assertions.assertFalse(
                                Files.exists(storageRoot.resolve(mapName)),
                                mapName + " must not be written to the IMap storage"));

        HazelcastInstance restarted = Hazelcast.newHazelcastInstance(hazelcastConfig(clusterName));
        try {
            Assertions.assertEquals("persisted", restarted.getMap(persistedMapName).get(1L));
            auxiliaryMapNames.forEach(
                    mapName ->
                            Assertions.assertTrue(
                                    restarted.getMap(mapName).isEmpty(),
                                    mapName + " must not be loaded again after a restart"));
        } finally {
            restarted.shutdown();
        }
    }

    /**
     * Hazelcast does not delete an entry from the map store when its TTL expires. Verifies that
     * after a restart an expired entry is not loaded again, and an entry put with a TTL keeps its
     * expiration time instead of never expiring.
     */
    @Test
    public void testEntriesKeepExpirationTimeAcrossRestart() {
        String clusterName = "file-map-store-expiration-" + System.nanoTime();
        String mapName = Constant.IMAP_FINISHED_JOB_STATE;
        long expirationTimeBeforeRestart;

        HazelcastInstance writer = Hazelcast.newHazelcastInstance(hazelcastConfig(clusterName));
        try {
            IMap<Long, String> map = writer.getMap(mapName);
            map.put(1L, "expired", 1, TimeUnit.SECONDS);
            map.put(2L, "expiring", 10, TimeUnit.MINUTES);
            map.put(3L, "never-expiring");
            expirationTimeBeforeRestart = map.getEntryView(2L).getExpirationTime();
            await().atMost(10, TimeUnit.SECONDS).until(() -> !map.containsKey(1L));
        } finally {
            writer.shutdown();
        }

        HazelcastInstance restarted = Hazelcast.newHazelcastInstance(hazelcastConfig(clusterName));
        try {
            IMap<Long, String> map = restarted.getMap(mapName);

            Assertions.assertNull(map.getEntryView(1L));
            Assertions.assertEquals(2, map.size());

            EntryView<Long, String> expiring = map.getEntryView(2L);
            Assertions.assertEquals("expiring", expiring.getValue());
            // Hazelcast keeps record times at second granularity.
            long drift = Math.abs(expiring.getExpirationTime() - expirationTimeBeforeRestart);
            Assertions.assertTrue(
                    drift <= TimeUnit.SECONDS.toMillis(2),
                    "expiration time moved by " + drift + " ms across the restart");

            EntryView<Long, String> neverExpiring = map.getEntryView(3L);
            Assertions.assertEquals("never-expiring", neverExpiring.getValue());
            Assertions.assertEquals(Long.MAX_VALUE, neverExpiring.getExpirationTime());
        } finally {
            restarted.shutdown();
        }
    }

    /** Verifies EAGER recovery from an actual compacted snapshot, including deletes and TTLs. */
    @Test
    public void testCompactedEntriesKeepStateAcrossRestart() {
        String clusterName = "file-map-store-compaction-" + System.nanoTime();
        String mapName = Constant.IMAP_FINISHED_JOB_STATE;
        Map<Object, Object> expected = new HashMap<>();
        expected.put(1L, "latest");
        expected.put(4L, "never-expiring");
        long expirationTimeBeforeRestart;

        HazelcastInstance writer =
                Hazelcast.newHazelcastInstance(hazelcastConfig(clusterName, true));
        try {
            IMap<Long, String> map = writer.getMap(mapName);
            map.put(1L, "old");
            map.put(2L, "deleted");
            map.put(3L, "expired", 1, TimeUnit.SECONDS);
            map.put(4L, "old");
            await().atMost(10, TimeUnit.SECONDS).until(() -> !map.containsKey(3L));

            map.delete(2L);
            for (int i = 0; i < 16; i++) {
                map.put(4L, "never-expiring");
            }
            // Write this update last so its presence proves the snapshot includes the mutations
            // above, rather than merely observing an earlier scheduled compaction.
            map.put(1L, "latest", 10, TimeUnit.MINUTES);
            expirationTimeBeforeRestart = map.getEntryView(1L).getExpirationTime();
            Path mapDirectory = tempDir.resolve("test-cluster").resolve(mapName);
            await().atMost(30, TimeUnit.SECONDS)
                    .until(() -> hasCompactedEntries(mapDirectory, expected));
        } finally {
            writer.shutdown();
        }

        HazelcastInstance restarted =
                Hazelcast.newHazelcastInstance(hazelcastConfig(clusterName, true));
        try {
            IMap<Long, String> map = restarted.getMap(mapName);
            Assertions.assertEquals(expected, new HashMap<>(map));
            Assertions.assertNull(map.getEntryView(2L));
            Assertions.assertNull(map.getEntryView(3L));
            long expirationDrift =
                    Math.abs(
                            map.getEntryView(1L).getExpirationTime() - expirationTimeBeforeRestart);
            Assertions.assertTrue(
                    expirationDrift <= TimeUnit.SECONDS.toMillis(2),
                    "expiration time moved by " + expirationDrift + " ms after compaction/restart");
            Assertions.assertEquals(Long.MAX_VALUE, map.getEntryView(4L).getExpirationTime());
        } finally {
            restarted.shutdown();
        }
    }

    private boolean hasCompactedEntries(Path mapDirectory, Map<Object, Object> expected)
            throws IOException {
        if (!Files.isDirectory(mapDirectory)) {
            return false;
        }
        List<Path> snapshots;
        try (Stream<Path> files = Files.walk(mapDirectory)) {
            snapshots =
                    files.filter(
                                    path ->
                                            path.getFileName().toString().contains("snapshot-")
                                                    && path.getFileName()
                                                            .toString()
                                                            .endsWith("wal.txt"))
                            .collect(Collectors.toList());
        } catch (UncheckedIOException e) {
            if (e.getCause() instanceof NoSuchFileException) {
                // The walk is lazy, so compaction can delete a replaced input or snapshot after
                // its directory entry was listed and before the walk visits it. The awaiting
                // caller walks again. Any other I/O failure stays visible.
                return false;
            }
            throw e;
        }
        WALReader reader =
                new WALReader(
                        FileSystem.getLocal(new Configuration()),
                        FileConfiguration.HDFS,
                        new ProtoStuffSerializer());
        for (Path snapshot : snapshots) {
            try {
                if (expected.equals(
                        reader.loadAllData(
                                new org.apache.hadoop.fs.Path(snapshot.toUri()),
                                Collections.emptySet()))) {
                    return true;
                }
            } catch (FileNotFoundException ignored) {
                // A newer compaction can replace this snapshot between listing and opening it.
            }
        }
        return false;
    }

    private Config hazelcastConfig(String clusterName) {
        return hazelcastConfig(clusterName, false);
    }

    private Config hazelcastConfig(String clusterName, boolean compactionEnabled) {
        Properties properties = buildLocalFsProperties(tempDir.toString());
        if (compactionEnabled) {
            properties.setProperty("compaction.enabled", "true");
            properties.setProperty("compaction.interval-seconds", "1");
            properties.setProperty("wal.segment-size", "1");
        }
        MapStoreConfig mapStoreConfig =
                new MapStoreConfig()
                        .setEnabled(true)
                        .setInitialLoadMode(MapStoreConfig.InitialLoadMode.EAGER)
                        .setFactoryClassName(FileMapStoreFactory.class.getName())
                        .setProperties(properties);

        Config config = new Config();
        config.setClusterName(clusterName);
        JoinConfig join = config.getNetworkConfig().getJoin();
        join.getMulticastConfig().setEnabled(false);
        join.getAutoDetectionConfig().setEnabled(false);
        config.addMapConfig(new MapConfig("engine*").setMapStoreConfig(mapStoreConfig));
        return config;
    }

    private Properties buildLocalFsProperties(String namespace) {
        Properties props = new Properties();
        // "hdfs" is the factoryIdentifier of IMapFileStorageFactory — covers local fs via
        // fs.defaultFS=file:///
        props.setProperty("type", "hdfs");
        props.setProperty("fs.defaultFS", "file:///");
        props.setProperty("fs.file.impl", "org.apache.hadoop.fs.LocalFileSystem");
        props.setProperty(FileConstants.FileInitProperties.BUSINESS_KEY, "test");
        props.setProperty(FileConstants.FileInitProperties.NAMESPACE_KEY, namespace);
        props.setProperty(FileConstants.FileInitProperties.CLUSTER_NAME, "test-cluster");
        return props;
    }
}
