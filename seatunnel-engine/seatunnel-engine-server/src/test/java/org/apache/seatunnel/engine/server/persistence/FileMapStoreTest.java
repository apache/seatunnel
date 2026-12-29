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
import org.apache.seatunnel.engine.imap.storage.file.common.FileConstants;
import org.apache.seatunnel.engine.server.common.statestore.EngineStateStoreNames;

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

import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Instant;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;
import java.util.Properties;
import java.util.concurrent.TimeUnit;

import static org.awaitility.Awaitility.await;
import static org.mockito.Mockito.mock;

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
        Assertions.assertNull(store.load("k"));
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

    @Test
    public void testSingleAndBulkLoadsPreservePersistedExpirationTime() {
        // Use a sub-second deadline to catch precision loss before Hazelcast converts it to a TTL.
        long expirationTime = Instant.parse("2100-01-01T00:00:00.123Z").toEpochMilli();
        Properties properties = buildLocalFsProperties(tempDir.toString());
        HazelcastInstance member = mock(HazelcastInstance.class);
        FileMapStore writer = new FileMapStore();
        writer.init(member, properties, "test-map");
        try {
            writer.store(1L, new MetadataAwareValue<>("finished", expirationTime));
        } finally {
            writer.destroy();
        }

        FileMapStore reader = new FileMapStore();
        reader.init(member, properties, "test-map");
        try {
            MetadataAwareValue<Object> loaded = reader.load(1L);
            Assertions.assertNotNull(loaded);
            Assertions.assertEquals("finished", loaded.getValue());
            Assertions.assertEquals(expirationTime, loaded.getExpirationTime());
            Assertions.assertEquals(
                    expirationTime,
                    reader.loadAll(Collections.singleton(1L)).get(1L).getExpirationTime());
        } finally {
            reader.destroy();
        }
    }

    @Test
    public void testSingleKeyReloadAfterEviction() {
        String clusterName = "file-map-store-eviction-" + System.nanoTime();
        HazelcastInstance member = Hazelcast.newHazelcastInstance(hazelcastConfig(clusterName));
        try {
            IMap<Long, String> map = member.getMap(Constant.IMAP_FINISHED_JOB_STATE);
            map.put(1L, "finished", 10, TimeUnit.MINUTES);
            long originalTtl = map.getEntryView(1L).getTtl();
            Assertions.assertEquals(TimeUnit.MINUTES.toMillis(10), originalTtl);

            // Evict before each read so both paths have to consult the same persisted entry.
            Assertions.assertTrue(map.evict(1L));
            Assertions.assertEquals(
                    Collections.singletonMap(1L, "finished"),
                    map.getAll(Collections.singleton(1L)));
            long bulkTtl = map.getEntryView(1L).getTtl();
            Assertions.assertTrue(bulkTtl > 0 && bulkTtl <= originalTtl);
            Assertions.assertTrue(map.evict(1L));
            Assertions.assertEquals("finished", map.get(1L));
            long singleKeyTtl = map.getEntryView(1L).getTtl();
            Assertions.assertTrue(singleKeyTtl > 0 && singleKeyTtl <= bulkTtl);

            map.delete(1L);
            Assertions.assertNull(map.get(1L));
            Assertions.assertNull(map.get(2L));
        } finally {
            member.shutdown();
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
        long originalTtl;

        HazelcastInstance writer = Hazelcast.newHazelcastInstance(hazelcastConfig(clusterName));
        try {
            IMap<Long, String> map = writer.getMap(mapName);
            map.put(1L, "expired", 1, TimeUnit.SECONDS);
            map.put(2L, "expiring", 10, TimeUnit.MINUTES);
            map.put(3L, "never-expiring");
            originalTtl = map.getEntryView(2L).getTtl();
            Assertions.assertEquals(TimeUnit.MINUTES.toMillis(10), originalTtl);
            await().atMost(10, TimeUnit.SECONDS).until(() -> !map.containsKey(1L));
        } finally {
            writer.shutdown();
        }

        HazelcastInstance restarted = Hazelcast.newHazelcastInstance(hazelcastConfig(clusterName));
        try {
            IMap<Long, String> map = restarted.getMap(mapName);

            Assertions.assertNull(map.getEntryView(1L));
            Assertions.assertNull(map.get(1L));
            Assertions.assertEquals(2, map.size());

            EntryView<Long, String> expiring = map.getEntryView(2L);
            Assertions.assertEquals("expiring", expiring.getValue());
            Assertions.assertTrue(expiring.getTtl() > 0 && expiring.getTtl() <= originalTtl);

            EntryView<Long, String> neverExpiring = map.getEntryView(3L);
            Assertions.assertEquals("never-expiring", neverExpiring.getValue());
            Assertions.assertEquals(Long.MAX_VALUE, neverExpiring.getExpirationTime());
        } finally {
            restarted.shutdown();
        }
    }

    private Config hazelcastConfig(String clusterName) {
        MapStoreConfig mapStoreConfig =
                new MapStoreConfig()
                        .setEnabled(true)
                        .setInitialLoadMode(MapStoreConfig.InitialLoadMode.EAGER)
                        .setFactoryClassName(FileMapStoreFactory.class.getName())
                        .setProperties(buildLocalFsProperties(tempDir.toString()));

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
