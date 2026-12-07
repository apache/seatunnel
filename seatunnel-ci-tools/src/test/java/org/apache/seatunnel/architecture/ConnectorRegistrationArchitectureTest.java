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

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/** Checks the installer list and exercises plugin mapping failures without compiling connectors. */
@Tag("architecture")
class ConnectorRegistrationArchitectureTest {
    /** Prevents the installer from processing the same artifact twice. */
    @Test
    void installerListsEachArtifactOnce() throws IOException {
        Path config = Paths.get("..", "config", "plugin_config");
        checkInstallerEntries(config, Files.readAllLines(config));
    }

    /** Verifies an intervening comment does not hide a second declaration of an artifact. */
    @Test
    void duplicateInstallerArtifactReportsBothDeclarationLines() {
        Path config = Paths.get("config", "plugin_config");
        List<String> entries =
                Arrays.asList(
                        "--connectors-v2--",
                        "connector-example",
                        "# A separate section",
                        "connector-example");
        AssertionError error =
                assertThrows(AssertionError.class, () -> checkInstallerEntries(config, entries));
        assertTrue(
                error.getMessage()
                        .contains(
                                config
                                        + ":4: duplicate installer artifact connector-example"
                                        + " (first declared on line 2)"));
    }

    /** Removing a sink mapping must fail even if the same artifact still has a source mapping. */
    @Test
    void requiresBothRolesOfTheSameArtifact() {
        Map<String, String> expected = exampleMappings();
        Map<String, String> actual = new HashMap<>(expected);
        actual.remove("seatunnel.sink.example");

        assertEquals(
                Collections.singletonList(
                        "Missing mapping seatunnel.sink.example = connector-example"),
                ConnectorPluginMappingRules.mappingErrors(expected, actual));
    }

    /** A mapping to another registered artifact must fail even when that artifact exists. */
    @Test
    void rejectsMappingsToAnotherArtifact() {
        Map<String, String> expected = exampleMappings();
        Map<String, String> actual = new HashMap<>(expected);
        actual.put("seatunnel.sink.example", "connector-other");

        assertEquals(
                Collections.singletonList(
                        "seatunnel.sink.example maps to connector-other but belongs to connector-example"),
                ConnectorPluginMappingRules.mappingErrors(expected, actual));
    }

    /** Provides a dual-role connector and another artifact that could be selected by mistake. */
    private static Map<String, String> exampleMappings() {
        Map<String, String> mappings = new HashMap<>();
        mappings.put("seatunnel.source.example", "connector-example");
        mappings.put("seatunnel.sink.example", "connector-example");
        mappings.put("seatunnel.source.other", "connector-other");
        return mappings;
    }

    /**
     * Reads entries as the installer does and reports the first and repeated line on a conflict.
     */
    private static void checkInstallerEntries(Path config, List<String> entries) {
        Map<String, Integer> firstLines = new HashMap<>();
        for (int index = 0; index < entries.size(); index++) {
            String artifact = entries.get(index);
            if (artifact.isEmpty() || artifact.startsWith("#") || artifact.startsWith("-")) {
                continue;
            }
            int line = index + 1;
            Integer first = firstLines.putIfAbsent(artifact, line);
            assertNull(
                    first,
                    () ->
                            config
                                    + ":"
                                    + line
                                    + ": duplicate installer artifact "
                                    + artifact
                                    + " (first declared on line "
                                    + first
                                    + ")");
        }
    }
}
