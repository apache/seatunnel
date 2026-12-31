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

import org.apache.seatunnel.architecture.rules.ConnectorSpiConflictRules;

import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.condition.EnabledIfSystemProperty;
import org.junit.jupiter.api.io.TempDir;

import java.io.IOException;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.util.Properties;

import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Compares legacy SPI and Factory identifiers across modules without combining their classpaths.
 */
@Tag("architecture")
class ConnectorSpiConflictTest {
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
        ConnectorSpiConflictRules.recordFactory(modern, "sink", "Shared", "ModernFactory");
        ConnectorSpiConflictRules.write(reports, "modern", modern);
        Properties legacy = new Properties();
        ConnectorSpiConflictRules.recordLegacy(legacy, "source", "Shared", "LegacySource");
        ConnectorSpiConflictRules.write(reports, "legacy", legacy);
        ConnectorSpiConflictRules.check(reports);

        ConnectorSpiConflictRules.recordLegacy(legacy, "sink", "Shared", "LegacySink");
        ConnectorSpiConflictRules.write(reports, "legacy", legacy);
        IllegalStateException error =
                assertThrows(
                        IllegalStateException.class,
                        () -> ConnectorSpiConflictRules.check(reports));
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
        ConnectorSpiConflictRules.check(Paths.get(System.getProperty("architecture.spiReports")));
    }
}
