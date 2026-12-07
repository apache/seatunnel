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

package org.apache.seatunnel.architecture;

import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.condition.EnabledIfSystemProperty;
import org.junit.jupiter.api.io.TempDir;

import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.util.List;
import java.util.Map;
import java.util.Properties;
import java.util.TreeMap;
import java.util.stream.Collectors;
import java.util.stream.Stream;

import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Compares legacy SPI and Factory identifiers across modules without combining their classpaths.
 */
@Tag("architecture")
class ConnectorSpiConflictTest {
    private static final String FACTORY_PREFIX = "factory.";
    private static final String LEGACY_PREFIX = "legacy.";

    /**
     * Reports a legacy provider and a Factory sharing the same identifier and role across separate
     * modules. The same identifier may appear in distinct roles.
     *
     * @param reports temporary directory holding the synthetic module inventories
     * @throws IOException if an inventory cannot be written or read
     */
    @Test
    void legacySpiConflictsAreCheckedAcrossModulesByRole(@TempDir Path reports) throws IOException {
        Properties modern = new Properties();
        recordFactory(modern, "sink", "Shared", "ModernFactory");
        write(reports, "modern", modern);
        Properties legacy = new Properties();
        recordLegacy(legacy, "source", "Shared", "LegacySource");
        write(reports, "legacy", legacy);
        check(reports);

        recordLegacy(legacy, "sink", "Shared", "LegacySink");
        write(reports, "legacy", legacy);
        IllegalStateException error =
                assertThrows(IllegalStateException.class, () -> check(reports));
        assertTrue(
                error.getMessage()
                        .contains(
                                "LegacySink still registers legacy SPI sink.Shared for Factory ModernFactory"));
    }

    /**
     * Checks the module inventories selected by {@code architecture.spiReports} for legacy SPI
     * conflicts across the reactor.
     *
     * @throws IOException if the configured inventory directory or a report cannot be read
     */
    @Test
    @EnabledIfSystemProperty(named = "architecture.spiReports", matches = ".+")
    void registeredConnectorSpisDoNotConflictAcrossModules() throws IOException {
        check(Paths.get(System.getProperty("architecture.spiReports")));
    }

    static void recordFactory(Properties entries, String role, String id, String provider) {
        entries.setProperty(FACTORY_PREFIX + role + "." + id, provider);
    }

    static void recordLegacy(Properties entries, String role, String id, String provider) {
        entries.setProperty(LEGACY_PREFIX + role + "." + id, provider);
    }

    static void write(Path directory, String artifact, Properties entries) throws IOException {
        try (OutputStream output =
                Files.newOutputStream(directory.resolve(artifact + ".properties"))) {
            entries.store(output, null);
        }
    }

    private static void check(Path directory) throws IOException {
        List<Path> reports;
        try (Stream<Path> files = Files.list(directory)) {
            reports =
                    files.filter(file -> file.getFileName().toString().endsWith(".properties"))
                            .sorted()
                            .collect(Collectors.toList());
        }
        if (reports.isEmpty()) {
            throw new IllegalStateException("No connector SPI inventories found in " + directory);
        }

        Map<String, String> factories = new TreeMap<>();
        Map<String, String> legacyProviders = new TreeMap<>();
        for (Path report : reports) {
            Properties entries = new Properties();
            try (InputStream input = Files.newInputStream(report)) {
                entries.load(input);
            }
            for (String key : entries.stringPropertyNames()) {
                if (key.startsWith(FACTORY_PREFIX)) {
                    factories.put(key.substring(FACTORY_PREFIX.length()), entries.getProperty(key));
                } else if (key.startsWith(LEGACY_PREFIX)) {
                    legacyProviders.put(
                            key.substring(LEGACY_PREFIX.length()), entries.getProperty(key));
                }
            }
        }

        List<String> conflicts =
                legacyProviders.entrySet().stream()
                        .filter(entry -> factories.containsKey(entry.getKey()))
                        .map(
                                entry ->
                                        entry.getValue()
                                                + " still registers legacy SPI "
                                                + entry.getKey()
                                                + " for Factory "
                                                + factories.get(entry.getKey()))
                        .collect(Collectors.toList());
        if (!conflicts.isEmpty()) {
            throw new IllegalStateException(String.join("\n", conflicts));
        }
    }
}
