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

import org.apache.seatunnel.engine.checkpoint.storage.PipelineState;
import org.apache.seatunnel.engine.checkpoint.storage.api.CheckpointStorage;
import org.apache.seatunnel.engine.checkpoint.storage.api.CheckpointStorageFactory;
import org.apache.seatunnel.engine.imap.storage.api.IMapStorage;
import org.apache.seatunnel.engine.imap.storage.api.IMapStorageFactory;

import java.nio.file.Path;
import java.util.Arrays;
import java.util.Map;
import java.util.ServiceLoader;

/** Executes a 3.1.0 storage consumer with the packaged engine and both generations of plugins. */
public final class LegacyStorageSpiProbe {
    public static void main(String[] args) throws Exception {
        boolean write = "write".equals(args[0]);
        Path root = Path.of(args[1]);
        IMapStorageFactory maps = ServiceLoader.load(IMapStorageFactory.class).stream()
                .map(ServiceLoader.Provider::get)
                .filter(factory -> "hdfs".equals(factory.factoryIdentifier()))
                .findFirst().orElseThrow();
        CheckpointStorageFactory snapshots = ServiceLoader.load(CheckpointStorageFactory.class).stream()
                .map(ServiceLoader.Provider::get)
                .filter(factory -> "localfile".equals(factory.factoryIdentifier()))
                .findFirst().orElseThrow();
        checkProvider(maps, write ? "release-storage-plugins.jar" : "seatunnel-engine-store-hazelcast-imap-file-");
        checkProvider(snapshots, write ? "release-storage-plugins.jar" : "seatunnel-engine-store-checkpoint-local-file-");
        IMapStorage map = maps.create(Map.of("businessName", "spi", "clusterName", "upgrade",
                "fs.defaultFS", "file:///", "namespace", root.resolve("map").toString()));
        CheckpointStorage storage = snapshots.create(Map.of("namespace", root.resolve("checkpoint").toString()));
        byte[] expected = {3, 1, 0};
        try {
            if (write) {
                map.store("released", 310L);
                storage.storeCheckPoint(PipelineState.builder()
                        .jobId("310").pipelineId(1).checkpointId(2).states(expected).build());
            } else if (!Long.valueOf(310L).equals(map.loadAll().get("released"))
                    || !Arrays.equals(expected, storage.getCheckpoint("310", "1", "2").getStates())) {
                throw new AssertionError("Could not read the released plugins' records");
            }
        } finally {
            map.destroy(false);
        }
    }

    private static void checkProvider(Object factory, String expected) throws Exception {
        Path jar = Path.of(factory.getClass().getProtectionDomain().getCodeSource().getLocation().toURI());
        if (!jar.getFileName().toString().startsWith(expected)) {
            throw new AssertionError("Unexpected storage provider " + jar);
        }
    }
}
