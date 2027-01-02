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

package org.apache.seatunnel.engine.core.classloader;

import org.apache.seatunnel.shade.com.google.common.annotations.VisibleForTesting;

import org.apache.seatunnel.common.config.Common;

import java.io.File;
import java.net.MalformedURLException;
import java.net.URISyntaxException;
import java.net.URL;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Collection;
import java.util.List;
import java.util.Optional;

/**
 * Finds the jars of a job on this node.
 *
 * <p>A job records the paths of its jars when it is submitted. After a node is upgraded, the
 * connector jars at those paths are replaced by the ones of the new version, which have other file
 * names. Only jars recorded directly under the connector directory have a corresponding file in the
 * flat previous-version directory.
 */
public final class ConnectorJarLocator {

    private final Path connectorDir;
    private final File previousVersionDir;

    /**
     * @param previousVersionConnectorDir directory with the connector jars of the previous version,
     *     or null or blank when there is none
     */
    public ConnectorJarLocator(String previousVersionConnectorDir) {
        this(Common.connectorDir(), previousVersionConnectorDir);
    }

    @VisibleForTesting
    public ConnectorJarLocator(Path connectorDir, String previousVersionConnectorDir) {
        this.connectorDir = connectorDir.toAbsolutePath();
        this.previousVersionDir =
                previousVersionConnectorDir == null || previousVersionConnectorDir.trim().isEmpty()
                        ? null
                        : new File(previousVersionConnectorDir.trim());
    }

    /** Returns the directory with the connector jars of the previous version, if configured. */
    public Optional<File> getPreviousVersionDir() {
        return Optional.ofNullable(previousVersionDir);
    }

    /**
     * Returns where the jar is on this node: its recorded path, or the file of the same name in the
     * previous-version directory. Empty when it is in neither place.
     */
    public Optional<URL> locate(URL jar) {
        File recorded;
        try {
            recorded = new File(jar.toURI());
        } catch (URISyntaxException | RuntimeException e) {
            return Optional.empty();
        }
        if (recorded.exists()) {
            return Optional.of(jar);
        }
        String fileName = recorded.getName();
        // A dependency in another directory may share the connector's file name.
        if (previousVersionDir == null
                || !fileName.endsWith(".jar")
                || !connectorDir.equals(recorded.toPath().getParent())) {
            return Optional.empty();
        }
        File previous = new File(previousVersionDir, fileName);
        if (!previous.isFile()) {
            return Optional.empty();
        }
        try {
            return Optional.of(previous.toURI().toURL());
        } catch (MalformedURLException e) {
            return Optional.empty();
        }
    }

    /** Returns the jars that are neither at their recorded path nor in the previous directory. */
    public List<URL> missing(Collection<URL> jars) {
        List<URL> missing = new ArrayList<>();
        for (URL jar : jars) {
            if (!locate(jar).isPresent()) {
                missing.add(jar);
            }
        }
        return missing;
    }
}
