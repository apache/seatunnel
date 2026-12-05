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
import org.apache.seatunnel.engine.core.job.JobInfo;
import org.apache.seatunnel.engine.imap.storage.api.IMapStorage;
import org.apache.seatunnel.engine.imap.storage.api.IMapStorageFactory;

import com.hazelcast.internal.serialization.InternalSerializationService;
import com.hazelcast.internal.serialization.impl.DefaultSerializationServiceBuilder;
import com.hazelcast.internal.serialization.impl.HeapData;

import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Arrays;
import java.util.HashMap;
import java.util.Map;
import java.util.ServiceLoader;

/** Executes a 3.1.0 storage consumer with the packaged engine and both generations of plugins. */
public final class LegacyStorageSpiProbe {
    public static void main(String[] args) throws Exception {
        boolean write = "write".equals(args[0]);
        if (!write && !"read".equals(args[0])) {
            throw new IllegalArgumentException("Unknown storage operation " + args[0]);
        }
        Path root = Path.of(args[1]);
        String releasedJar = args.length == 3 ? args[2] : null;
        IMapStorageFactory maps =
                ServiceLoader.load(IMapStorageFactory.class).stream()
                        .map(ServiceLoader.Provider::get)
                        .filter(factory -> "hdfs".equals(factory.factoryIdentifier()))
                        .findFirst()
                        .orElseThrow();
        checkProvider(maps, releasedJar, "seatunnel-engine-store-hazelcast-imap-file-");
        IMapStorage map =
                maps.create(
                        Map.of(
                                "businessName",
                                "spi",
                                "clusterName",
                                "upgrade",
                                "fs.defaultFS",
                                "file:///",
                                "namespace",
                                root.resolve("map").toString()));
        try {
            checkMap(map, root, write);
        } finally {
            map.destroy(false);
        }
        checkCheckpoint(
                "localfile",
                "seatunnel-engine-store-checkpoint-local-file-",
                root,
                releasedJar,
                write);
        checkCheckpoint(
                "hdfs", "seatunnel-engine-store-checkpoint-hdfs-", root, releasedJar, write);
    }

    private static void checkMap(IMapStorage map, Path root, boolean write) throws Exception {
        InternalSerializationService serialization =
                (InternalSerializationService) new DefaultSerializationServiceBuilder().build();
        try {
            JobInfo expected = new JobInfo(310L, serialization.toData("accepted deployment"));
            byte[] wire = serialization.toData(expected).toByteArray();
            Path file = root.resolve("job-info.bin");
            if (write) {
                if (!map.store("job", 310L) || !map.store("registration", expected)) {
                    throw new AssertionError("Could not persist the job registration in " + root);
                }
                Files.write(file, wire);
                return;
            }

            Map<Object, Object> entries = map.loadAll();
            if (!Long.valueOf(310L).equals(entries.get("job"))
                    || !expected.equals(entries.get("registration"))) {
                throw new AssertionError("Could not recover the IMap registration in " + root);
            }
            byte[] saved = Files.readAllBytes(file);
            if (!Arrays.equals(wire, saved)
                    || !expected.equals(serialization.toObject(new HeapData(saved)))) {
                throw new AssertionError("JobInfo's Hazelcast wire format changed");
            }
        } finally {
            serialization.dispose();
        }
    }

    private static void checkCheckpoint(
            String id, String artifact, Path root, String releasedJar, boolean write)
            throws Exception {
        CheckpointStorageFactory factory =
                ServiceLoader.load(CheckpointStorageFactory.class).stream()
                        .map(ServiceLoader.Provider::get)
                        .filter(provider -> id.equals(provider.factoryIdentifier()))
                        .findFirst()
                        .orElseThrow();
        checkProvider(factory, releasedJar, artifact);
        // The 3.1.0 Hadoop provider consumes entries from its configuration during initialization.
        Map<String, String> configuration = new HashMap<>();
        configuration.put("namespace", root.resolve(id).toString());
        CheckpointStorage storage = factory.create(configuration);
        byte[] expected = {3, 1, 0};
        if (write) {
            storage.storeCheckPoint(
                    PipelineState.builder()
                            .jobId("310")
                            .pipelineId(1)
                            .checkpointId(2)
                            .states(expected)
                            .build());
        } else {
            PipelineState state = storage.getCheckpoint("310", "1", "2");
            if (state == null || !Arrays.equals(expected, state.getStates())) {
                throw new AssertionError("Could not recover the " + id + " checkpoint in " + root);
            }
        }
    }

    private static void checkProvider(Object factory, String releasedJar, String artifact)
            throws Exception {
        Path jar =
                Path.of(
                        factory.getClass()
                                .getProtectionDomain()
                                .getCodeSource()
                                .getLocation()
                                .toURI());
        String name = jar.getFileName().toString();
        boolean matches =
                releasedJar == null ? name.startsWith(artifact) : name.equals(releasedJar);
        if (!matches) {
            throw new AssertionError("Unexpected storage provider " + jar);
        }
    }
}
