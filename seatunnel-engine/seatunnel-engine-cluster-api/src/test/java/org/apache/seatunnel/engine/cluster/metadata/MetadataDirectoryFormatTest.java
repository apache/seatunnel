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

package org.apache.seatunnel.engine.cluster.metadata;

import org.apache.seatunnel.engine.cluster.exception.ClusterException;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.UUID;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

class MetadataDirectoryFormatTest {

    @TempDir Path tempDir;

    @Test
    void recordsAClusterIdThatSurvivesReinitialization() {
        Path directory = tempDir.resolve("metadata");

        String clusterId = MetadataDirectoryFormat.initialize(directory, "prod");

        assertEquals(clusterId, MetadataDirectoryFormat.readClusterId(directory).orElse(null));
        assertEquals("prod", MetadataDirectoryFormat.readClusterName(directory).orElse(null));
        assertEquals(clusterId, MetadataDirectoryFormat.initialize(directory, "prod"));
        assertTrue(Files.exists(directory.resolve(MetadataDirectoryFormat.MARKER_FILE)));
    }

    @Test
    void refusesADirectoryFromAnotherCluster() {
        Path directory = tempDir.resolve("metadata");
        MetadataDirectoryFormat.initialize(directory, "prod");

        ClusterException error =
                assertThrows(
                        ClusterException.class,
                        () -> MetadataDirectoryFormat.initialize(directory, "staging"));

        assertTrue(error.getMessage().contains("belongs to cluster 'prod'"));
        assertTrue(error.getMessage().contains("'staging'"));
        assertEquals("prod", MetadataDirectoryFormat.readClusterName(directory).orElse(null));
    }

    @Test
    void recordsASuppliedClusterIdAndRefusesAnotherOne() {
        Path directory = tempDir.resolve("metadata");
        String sharedId = UUID.randomUUID().toString();

        assertEquals(sharedId, MetadataDirectoryFormat.initialize(directory, "prod", sharedId));
        assertEquals(sharedId, MetadataDirectoryFormat.readClusterId(directory).orElse(null));
        assertEquals(sharedId, MetadataDirectoryFormat.initialize(directory, "prod", sharedId));

        String otherId = UUID.randomUUID().toString();
        ClusterException error =
                assertThrows(
                        ClusterException.class,
                        () -> MetadataDirectoryFormat.initialize(directory, "prod", otherId));
        assertTrue(error.getMessage().contains("cluster id"));
        assertTrue(error.getMessage().contains(sharedId));
        assertEquals(sharedId, MetadataDirectoryFormat.readClusterId(directory).orElse(null));
    }

    @Test
    void rejectsAnInvalidClusterId() {
        Path directory = tempDir.resolve("metadata");

        assertThrows(
                IllegalArgumentException.class,
                () -> MetadataDirectoryFormat.initialize(directory, "prod", "not-a-uuid"));
        assertFalse(Files.exists(directory.resolve(MetadataDirectoryFormat.MARKER_FILE)));
    }

    @Test
    void keepsRaftStorageApartFromTheMarker() {
        Path directory = tempDir.resolve("metadata");
        MetadataDirectoryFormat.initialize(directory, "prod");

        Path raft = MetadataDirectoryFormat.raftStorageDirectory(directory);

        assertEquals(directory.resolve("raft"), raft);
        assertFalse(Files.exists(raft));
        assertTrue(Files.exists(directory.resolve(MetadataDirectoryFormat.MARKER_FILE)));
    }

    @Test
    void reportsAnIncompleteMarker() throws Exception {
        Path directory = tempDir.resolve("metadata");
        Files.createDirectories(directory);
        Files.write(
                directory.resolve(MetadataDirectoryFormat.MARKER_FILE),
                "version=1\n".getBytes(StandardCharsets.UTF_8));

        ClusterException error =
                assertThrows(
                        ClusterException.class,
                        () -> MetadataDirectoryFormat.initialize(directory, "prod"));
        assertTrue(error.getMessage().contains("is incomplete"));
    }
}
