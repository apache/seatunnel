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

import org.apache.seatunnel.api.annotation.Experimental;
import org.apache.seatunnel.engine.cluster.exception.ClusterException;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.AtomicMoveNotSupportedException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardCopyOption;
import java.util.Objects;
import java.util.Optional;
import java.util.UUID;

/**
 * The durable identity of a controller metadata directory.
 *
 * <p>Initializing a directory records a generated cluster id and the cluster name it belongs to.
 * Starting a controller then verifies the name, so a directory left over from another cluster — the
 * typical mistake when a host is re-imaged or a data disk is reused — is reported instead of
 * silently joining a controller with a foreign metadata log.
 *
 * <p>The marker is a small text file next to the Raft storage; it carries no engine state and can
 * be read without Ratis, which is what the {@code format} command needs.
 */
@Experimental
public final class MetadataDirectoryFormat {

    /** Marker file inside a controller's metadata directory. */
    public static final String MARKER_FILE = "cluster.id";

    /**
     * Lock file a running controller holds for the lifetime of its metadata directory.
     *
     * <p>Two controller processes sharing one directory would interleave two Raft logs, so the
     * second process is refused before it opens Ratis storage.
     */
    public static final String LOCK_FILE = "controller.lock";

    private static final String VERSION_KEY = "version";
    private static final String ID_KEY = "cluster-id";
    private static final String NAME_KEY = "cluster-name";
    private static final String CURRENT_VERSION = "1";

    private MetadataDirectoryFormat() {}

    /**
     * Creates a metadata directory, or verifies that an existing one belongs to the same cluster.
     *
     * <p>Idempotent for the same cluster. A directory that belongs to another cluster is rejected:
     * re-using it would mix two metadata logs under one controller.
     *
     * @param directory metadata directory
     * @param clusterName cluster the controller is configured for
     * @return the cluster id recorded in the directory
     * @throws ClusterException when the directory belongs to a different cluster
     * @throws UncheckedIOException when the directory cannot be created or written
     */
    public static String initialize(Path directory, String clusterName) {
        return initialize(directory, clusterName, null);
    }

    /**
     * Creates a metadata directory with a caller-supplied cluster id.
     *
     * <p>Every controller of one cluster must use the same id, because it is also the Raft group
     * id. A multi-controller installation therefore initializes one directory, then passes its id
     * to the {@code format} command on the other controllers. An existing directory that records a
     * different id is refused rather than overwritten.
     *
     * @param directory metadata directory
     * @param clusterName cluster the controller is configured for
     * @param clusterId cluster id to record, or null to generate one
     * @return the cluster id recorded in the directory
     * @throws ClusterException when the directory belongs to a different cluster or id
     * @throws IllegalArgumentException when the supplied id is not a UUID
     * @throws UncheckedIOException when the directory cannot be created or written
     */
    public static String initialize(Path directory, String clusterName, String clusterId) {
        Objects.requireNonNull(directory, "directory");
        requireText(clusterName, "clusterName");
        String requestedId = clusterId == null ? null : requireUuid(clusterId);
        try {
            Files.createDirectories(directory);
            Optional<Marker> existing = readMarker(directory);
            if (existing.isPresent()) {
                Marker marker = existing.get();
                if (!CURRENT_VERSION.equals(marker.version)) {
                    throw new ClusterException(
                            "Metadata directory "
                                    + directory.toAbsolutePath()
                                    + " uses format version "
                                    + marker.version
                                    + ", this build supports "
                                    + CURRENT_VERSION);
                }
                if (!marker.clusterName.equals(clusterName)) {
                    throw new ClusterException(
                            "Metadata directory "
                                    + directory.toAbsolutePath()
                                    + " belongs to cluster '"
                                    + marker.clusterName
                                    + "', but this node is configured for '"
                                    + clusterName
                                    + "'. Point cluster.controller.metadata-dir at this "
                                    + "cluster's directory, or initialize a new one.");
                }
                if (requestedId != null && !requestedId.equals(marker.clusterId)) {
                    throw new ClusterException(
                            "Metadata directory "
                                    + directory.toAbsolutePath()
                                    + " belongs to cluster id "
                                    + marker.clusterId
                                    + ", but the configured cluster id is "
                                    + requestedId
                                    + ". Use the id of the cluster's other controllers, or "
                                    + "initialize a new directory.");
                }
                return marker.clusterId;
            }
            String recordedId = requestedId == null ? UUID.randomUUID().toString() : requestedId;
            writeMarker(directory, recordedId, clusterName);
            return recordedId;
        } catch (IOException e) {
            throw new UncheckedIOException(
                    "Cannot initialize metadata directory " + directory.toAbsolutePath(), e);
        }
    }

    /**
     * Reads the cluster id recorded in a directory.
     *
     * @param directory metadata directory
     * @return the cluster id, or empty when the directory is not initialized
     */
    public static Optional<String> readClusterId(Path directory) {
        return readMarkerQuietly(directory).map(marker -> marker.clusterId);
    }

    /**
     * Reads the cluster name recorded in a directory.
     *
     * @param directory metadata directory
     * @return the cluster name, or empty when the directory is not initialized
     */
    public static Optional<String> readClusterName(Path directory) {
        return readMarkerQuietly(directory).map(marker -> marker.clusterName);
    }

    /**
     * Returns the subdirectory that holds the Raft log and snapshots.
     *
     * <p>The marker and the Raft storage have to stay apart: Ratis only formats a storage directory
     * that is empty, so a marker in the same directory would make the first start fail.
     *
     * @param directory metadata directory
     * @return storage directory for Ratis
     */
    public static Path raftStorageDirectory(Path directory) {
        return directory.resolve("raft");
    }

    private static Optional<Marker> readMarkerQuietly(Path directory) {
        try {
            return readMarker(directory);
        } catch (IOException e) {
            throw new UncheckedIOException(
                    "Cannot read metadata directory " + directory.toAbsolutePath(), e);
        }
    }

    private static Optional<Marker> readMarker(Path directory) throws IOException {
        Path markerFile = directory.resolve(MARKER_FILE);
        if (!Files.isRegularFile(markerFile)) {
            return Optional.empty();
        }
        String version = null;
        String clusterId = null;
        String clusterName = null;
        for (String line : Files.readAllLines(markerFile, StandardCharsets.UTF_8)) {
            int equals = line.indexOf('=');
            if (equals <= 0) {
                continue;
            }
            String key = line.substring(0, equals).trim();
            String value = line.substring(equals + 1).trim();
            if (VERSION_KEY.equals(key)) {
                version = value;
            } else if (ID_KEY.equals(key)) {
                clusterId = value;
            } else if (NAME_KEY.equals(key)) {
                clusterName = value;
            }
        }
        if (version == null || clusterId == null || clusterName == null) {
            throw new ClusterException(
                    "Metadata marker " + markerFile.toAbsolutePath() + " is incomplete");
        }
        return Optional.of(new Marker(version, clusterId, clusterName));
    }

    private static void writeMarker(Path directory, String clusterId, String clusterName)
            throws IOException {
        Path markerFile = directory.resolve(MARKER_FILE);
        Path temporary = directory.resolve(MARKER_FILE + ".tmp");
        String content =
                VERSION_KEY
                        + '='
                        + CURRENT_VERSION
                        + '\n'
                        + ID_KEY
                        + '='
                        + clusterId
                        + '\n'
                        + NAME_KEY
                        + '='
                        + clusterName
                        + '\n';
        Files.write(temporary, content.getBytes(StandardCharsets.UTF_8));
        try {
            Files.move(
                    temporary,
                    markerFile,
                    StandardCopyOption.ATOMIC_MOVE,
                    StandardCopyOption.REPLACE_EXISTING);
        } catch (AtomicMoveNotSupportedException e) {
            Files.move(temporary, markerFile, StandardCopyOption.REPLACE_EXISTING);
        }
    }

    private static void requireText(String value, String name) {
        if (value == null || value.trim().isEmpty()) {
            throw new IllegalArgumentException(name + " must not be empty");
        }
    }

    private static String requireUuid(String value) {
        try {
            return UUID.fromString(value.trim()).toString();
        } catch (IllegalArgumentException e) {
            throw new IllegalArgumentException("clusterId must be a UUID, got '" + value + "'", e);
        }
    }

    private static final class Marker {
        private final String version;
        private final String clusterId;
        private final String clusterName;

        private Marker(String version, String clusterId, String clusterName) {
            this.version = version;
            this.clusterId = clusterId;
            this.clusterName = clusterName;
        }
    }
}
