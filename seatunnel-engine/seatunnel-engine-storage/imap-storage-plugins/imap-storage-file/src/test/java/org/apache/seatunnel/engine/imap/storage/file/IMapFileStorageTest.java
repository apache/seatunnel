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

package org.apache.seatunnel.engine.imap.storage.file;

import org.apache.seatunnel.engine.imap.storage.api.ExpirableValue;
import org.apache.seatunnel.engine.imap.storage.file.bean.IMapFileData;
import org.apache.seatunnel.engine.imap.storage.file.common.FileConstants;
import org.apache.seatunnel.engine.imap.storage.file.wal.reader.DefaultReader;
import org.apache.seatunnel.engine.serializer.api.Serializer;
import org.apache.seatunnel.engine.serializer.protobuf.ProtoStuffSerializer;

import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.fs.FileSystem;
import org.apache.hadoop.fs.Path;

import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Assumptions;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.condition.EnabledOnOs;

import java.io.IOException;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

import static org.apache.seatunnel.engine.imap.storage.file.common.FileConstants.FileInitProperties.WRITE_DATA_TIMEOUT_MILLISECONDS_KEY;
import static org.awaitility.Awaitility.await;
import static org.junit.jupiter.api.condition.OS.LINUX;
import static org.junit.jupiter.api.condition.OS.MAC;

@EnabledOnOs({LINUX, MAC})
public class IMapFileStorageTest {

    private static final Configuration CONF;

    private static final IMapFileStorage STORAGE;

    static {
        CONF = new Configuration();
        CONF.set("fs.defaultFS", "file:///");
        CONF.set("fs.file.impl", "org.apache.hadoop.fs.LocalFileSystem");
        STORAGE = new IMapFileStorage();

        Map<String, Object> properties = new HashMap<>();
        properties.put("fs.defaultFS", "file:///");
        properties.put("fs.file.impl", "org.apache.hadoop.fs.LocalFileSystem");
        properties.put(FileConstants.FileInitProperties.BUSINESS_KEY, "random");
        properties.put(FileConstants.FileInitProperties.NAMESPACE_KEY, "/tmp/imap-kris-test/2");
        properties.put(FileConstants.FileInitProperties.CLUSTER_NAME, "test-one");
        properties.put(WRITE_DATA_TIMEOUT_MILLISECONDS_KEY, 60L);

        STORAGE.initialize(properties);
    }

    @Test
    void testAll() {

        List<Object> keys = new ArrayList<>();
        String key1Index = "key1";
        String key2Index = "key2";
        String key50Index = "key50";

        AtomicInteger dataSize = new AtomicInteger();
        Long keyValue = 123456789L;
        for (int i = 0; i < 100; i++) {
            String key = "key" + i;
            Long value = System.currentTimeMillis();

            if (i == 50) {
                // delete
                STORAGE.delete(key1Index);
                keys.remove(key1Index);
                // update
                STORAGE.store(key2Index, keyValue);
                keys.add(key2Index);
                value = keyValue;
                new Thread(() -> dataSize.set(STORAGE.loadAll().size())).start();
            }
            STORAGE.store(key, value);
            keys.add(key);
            STORAGE.delete(key1Index);
            keys.remove(key1Index);
        }

        await().atMost(1, TimeUnit.SECONDS).until(dataSize::get, size -> size > 0);
        Map<Object, Object> loadAllDatas = STORAGE.loadAll();
        Assertions.assertTrue(dataSize.get() >= 50);
        Assertions.assertEquals(keyValue, loadAllDatas.get(key50Index));
        Assertions.assertEquals(keyValue, loadAllDatas.get(key2Index));
        Assertions.assertNull(loadAllDatas.get(key1Index));

        STORAGE.deleteAll(keys);
    }

    /**
     * Consecutive writes of one key are usually stamped with the same millisecond, so their
     * timestamps cannot tell which of them is the latest. Verifies that the one made last is
     * loaded.
     */
    @Test
    void testLoadsLastWriteOfOneKeyWithinTheSameMillisecond() throws IOException {
        int keyCount = 100;
        List<Object> keys = new ArrayList<>();
        for (int i = 0; i < keyCount; i++) {
            // "value-a" sorts before "value-b" and a delete before a value, which is how a
            // timestamp collision is resolved when the write order is not known.
            Assertions.assertTrue(STORAGE.store("overwritten" + i, "value-a"));
            Assertions.assertTrue(STORAGE.store("overwritten" + i, "value-b"));
            Assertions.assertTrue(STORAGE.delete("recreated" + i));
            Assertions.assertTrue(STORAGE.store("recreated" + i, "value"));
            Assertions.assertTrue(STORAGE.store("removed" + i, "value"));
            Assertions.assertTrue(STORAGE.delete("removed" + i));
            keys.addAll(Arrays.asList("overwritten" + i, "recreated" + i, "removed" + i));
        }

        Map<Object, Object> loaded = STORAGE.loadAll();
        for (int i = 0; i < keyCount; i++) {
            Assertions.assertEquals("value-b", loaded.get("overwritten" + i));
            Assertions.assertEquals("value", loaded.get("recreated" + i));
            Assertions.assertFalse(loaded.containsKey("removed" + i));
        }
        int collidedKeyCount = countKeysWrittenTwiceWithOneTimestamp(new HashSet<>(keys));

        STORAGE.deleteAll(keys);
        // The storage reads the clock itself, so the test cannot make two writes share a timestamp.
        Assumptions.assumeTrue(
                collidedKeyCount > 0,
                "No key was written twice within one millisecond, so this run did not cover it");
    }

    /** Counts the keys of which the storage has stamped two writes with the same timestamp. */
    private static int countKeysWrittenTwiceWithOneTimestamp(Set<Object> keys) throws IOException {
        Serializer serializer = new ProtoStuffSerializer();
        DefaultReader reader = new DefaultReader();
        reader.initialize(FileSystem.get(CONF), serializer);
        Path region =
                new Path(
                        STORAGE.namespace + "/" + STORAGE.clusterName + "/" + STORAGE.businessName,
                        STORAGE.region);

        Map<Object, Set<Long>> timestamps = new HashMap<>();
        Set<Object> collidedKeys = new HashSet<>();
        for (IMapFileData written : reader.readAllData(region)) {
            Object key = serializer.deserialize(written.getKey(), String.class);
            if (keys.contains(key)
                    && !timestamps
                            .computeIfAbsent(key, ignored -> new HashSet<>())
                            .add(written.getTimestamp())) {
                collidedKeys.add(key);
            }
        }
        return collidedKeys.size();
    }

    @Test
    void testStoreWithExpirationTime() {
        long expirationTime = System.currentTimeMillis() + TimeUnit.MINUTES.toMillis(10);
        STORAGE.store("expiring", 1L, expirationTime);
        STORAGE.store("expired", 2L, System.currentTimeMillis() - 1);
        Map<Object, ExpirableValue> batch = new HashMap<>();
        batch.put("batch-expiring", new ExpirableValue(3L, expirationTime));
        batch.put("batch-never-expiring", new ExpirableValue(4L));
        Assertions.assertTrue(STORAGE.storeAllWithExpirationTime(batch).isEmpty());

        Map<Object, ExpirableValue> loaded = STORAGE.loadAllWithExpirationTime();
        Assertions.assertEquals(new ExpirableValue(1L, expirationTime), loaded.get("expiring"));
        Assertions.assertEquals(
                new ExpirableValue(3L, expirationTime), loaded.get("batch-expiring"));
        Assertions.assertEquals(new ExpirableValue(4L), loaded.get("batch-never-expiring"));
        Assertions.assertFalse(loaded.containsKey("expired"));
        Assertions.assertFalse(STORAGE.loadAll().containsKey("expired"));
        Assertions.assertFalse(STORAGE.loadAllKeys().contains("expired"));

        STORAGE.deleteAll(
                Arrays.asList("expiring", "expired", "batch-expiring", "batch-never-expiring"));
    }

    @Test
    void testStoreArray() {
        Long[] data = new Long[10];
        data[6] = 111111111L;
        STORAGE.store("array", data);
        Long[] array = (Long[]) STORAGE.loadAll().get("array");
        Assertions.assertEquals(array[6], 111111111L);
    }

    @AfterAll
    static void afterAll() throws IOException {
        FileSystem.get(CONF).delete(new Path("/tmp/imap-kris-test/2"), true);
    }
}
