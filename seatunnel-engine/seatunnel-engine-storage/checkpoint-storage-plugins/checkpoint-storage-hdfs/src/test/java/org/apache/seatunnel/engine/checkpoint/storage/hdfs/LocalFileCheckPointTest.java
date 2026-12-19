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

package org.apache.seatunnel.engine.checkpoint.storage.hdfs;

import org.apache.seatunnel.engine.checkpoint.storage.exception.CheckpointStorageException;

import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.condition.EnabledOnOs;
import org.junit.jupiter.api.condition.OS;
import org.junit.jupiter.api.io.TempDir;

import java.nio.file.Path;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CyclicBarrier;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;

@EnabledOnOs({OS.LINUX, OS.MAC})
public class LocalFileCheckPointTest extends AbstractFileCheckPointTest {

    private final HdfsStorageFactory factory = new HdfsStorageFactory();

    @BeforeAll
    public static void setup() throws CheckpointStorageException {
        STORAGE = new HdfsStorage(Map.of("namespace", "/tmp/", "disable.cache", "false"));
        initStorageData();
    }

    @Test
    void testFactoryUsesConfigurationSnapshot(@TempDir Path root) throws Exception {
        String firstPath = root.resolve("first").toString();
        String secondPath = root.resolve("second").toString();
        Map<String, String> original =
                Map.of("storage.type", "local", "namespace", firstPath, "disable.cache", "true");
        Map<String, String> config = new HashMap<>(original);
        HdfsStorage first = (HdfsStorage) factory.create(config);
        Assertions.assertEquals(original, config);

        config.put("namespace", secondPath);
        HdfsStorage second = (HdfsStorage) factory.create(config);
        Assertions.assertNotSame(first, second);
        Assertions.assertEquals(firstPath + "/", first.getStorageParentDirectory());
        Assertions.assertEquals(secondPath + "/", second.getStorageParentDirectory());
        Assertions.assertSame(first, new HdfsStorageFactory().create(original));
        Assertions.assertSame(first, factory.create(Map.of("namespace", firstPath + "/")));
    }

    @Test
    void testEquivalentDefaults() throws Exception {
        HdfsStorage storage = (HdfsStorage) factory.create(Map.of());
        Assertions.assertSame(storage, factory.create(Map.of("namespace", " ")));
        Assertions.assertNotSame(storage, factory.create(Map.of("disable.cache", "false")));
        Assertions.assertSame(
                storage,
                factory.create(
                        Map.of(
                                "storage.type", "LOCAL",
                                "namespace", storage.getStorageParentDirectory(),
                                "disable.cache", "TRUE",
                                "fs.defaultFS", "file:///")));
    }

    @Test
    void testFileSystemSettingsAndStorageType() throws Exception {
        Map<String, String> config = new HashMap<>();
        config.put("fs.defaultFS", "file:///");
        HdfsStorage local = (HdfsStorage) factory.create(config);
        config.put("storage.type", "hdfs");
        HdfsStorage hdfs = (HdfsStorage) factory.create(config);
        Assertions.assertNotSame(local, hdfs);

        config.put("fs.defaultFS", "file:///other");
        HdfsStorage other = (HdfsStorage) factory.create(config);
        Assertions.assertNotSame(hdfs, other);
        Assertions.assertEquals("file:///", hdfs.fs.getConf().get("fs.defaultFS"));
        Assertions.assertEquals("file:///other", other.fs.getConf().get("fs.defaultFS"));
    }

    @Test
    void testHadoopPropertiesWithFileSystemCaching() throws Exception {
        Map<String, String> config = new HashMap<>();
        config.put("storage.type", "hdfs");
        config.put("fs.defaultFS", "file:///");
        config.put("disable.cache", "false");
        config.put("seatunnel.hadoop.io.file.buffer.size", "8192");
        HdfsStorage first = (HdfsStorage) factory.create(config);
        config.put("seatunnel.hadoop.io.file.buffer.size", "16384");
        HdfsStorage second = (HdfsStorage) factory.create(config);
        Assertions.assertNotSame(first, second);
        Assertions.assertEquals("8192", first.fs.getConf().get("io.file.buffer.size"));
        Assertions.assertEquals("16384", second.fs.getConf().get("io.file.buffer.size"));
        Assertions.assertSame(second, factory.create(config));
    }

    @Test
    void testInvalidConfigurationAfterSuccessfulCreation() throws Exception {
        HdfsStorage local = (HdfsStorage) factory.create(Map.of());
        Assertions.assertThrows(
                IllegalArgumentException.class,
                () -> factory.create(Map.of("storage.type", "hdfs")));
        Assertions.assertSame(local, factory.create(Map.of()));
    }

    @Test
    void testReconfiguredStorageIsNotReused(@TempDir Path root) throws Exception {
        Map<String, String> original = Map.of("namespace", root.toString());
        HdfsStorage storage = (HdfsStorage) factory.create(original);
        String other = root.resolve("other").toString();
        Assertions.assertThrows(
                IllegalArgumentException.class,
                () -> storage.initStorage(Map.of("storage.type", "hdfs", "namespace", other)));
        Assertions.assertEquals(root + "/", storage.getStorageParentDirectory());
        Assertions.assertSame(storage, factory.create(original));

        storage.initStorage(Map.of("namespace", root.toString(), "disable.cache", "false"));
        HdfsStorage replacement = (HdfsStorage) factory.create(original);
        Assertions.assertNotSame(storage, replacement);
        replacement.setStorageNameSpace(other);
        Assertions.assertEquals(
                root + "/", ((HdfsStorage) factory.create(original)).getStorageParentDirectory());
    }

    @Test
    void testConcurrentCreation(@TempDir Path root) throws Exception {
        int workers = 8;
        CyclicBarrier start = new CyclicBarrier(workers);
        ExecutorService executor = Executors.newFixedThreadPool(workers);
        List<Future<HdfsStorage>> results = new ArrayList<>();
        try {
            for (int i = 0; i < workers; i++) {
                String namespace = root.resolve("group" + i % 2).toString();
                results.add(
                        executor.submit(
                                () -> {
                                    start.await(10, TimeUnit.SECONDS);
                                    return (HdfsStorage)
                                            factory.create(Map.of("namespace", namespace));
                                }));
            }
            for (int i = 0; i < workers; i++) {
                HdfsStorage storage = results.get(i).get(30, TimeUnit.SECONDS);
                Assertions.assertEquals(
                        root.resolve("group" + i % 2) + "/", storage.getStorageParentDirectory());
                Assertions.assertSame(results.get(i % 2).get(), storage);
            }
        } finally {
            executor.shutdownNow();
        }
    }
}
