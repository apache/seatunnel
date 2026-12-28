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

package org.apache.seatunnel.api;

import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

import java.io.BufferedReader;
import java.io.IOException;
import java.io.InputStream;
import java.io.InputStreamReader;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.util.Arrays;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.TreeMap;
import java.util.TreeSet;
import java.util.regex.Matcher;
import java.util.regex.Pattern;
import java.util.stream.Stream;

/**
 * Enforces the G1 dependency boundary on the engine business modules.
 *
 * <p>The design keeps {@code com.hazelcast} out of the engine business layer: only the Hazelcast
 * implementation modules may depend on it. The M1 split removes the existing references class by
 * class, so this gate is a ratchet. Every current import is recorded in {@code
 * hazelcast-import-baseline.tsv}; an import that is not recorded fails the build, and a recorded
 * entry that no longer exists must be removed from the baseline. Entries may only shrink, so a new
 * feature cannot move Hazelcast back into the business layer while the migration is in progress.
 */
public class HazelcastImportBoundaryTest {

    private static final List<String> BUSINESS_MODULES =
            Arrays.asList(
                    "seatunnel-engine/seatunnel-engine-common",
                    "seatunnel-engine/seatunnel-engine-core",
                    "seatunnel-engine/seatunnel-engine-server");

    private static final Pattern HAZELCAST_IMPORT =
            Pattern.compile(
                    "^\\s*import\\s+(?:static\\s+)?(com\\.hazelcast\\.[A-Za-z0-9_.]+)\\s*;");

    private static final String BASELINE_RESOURCE = "/hazelcast-import-baseline.tsv";

    @Test
    public void noHazelcastImportEscapesTheBaseline() throws IOException {
        Path repositoryRoot = repositoryRoot();
        Map<String, Set<String>> current = scan(repositoryRoot);
        Map<String, Set<String>> baseline = readBaseline();

        Map<String, Set<String>> added = new TreeMap<>();
        for (Map.Entry<String, Set<String>> entry : current.entrySet()) {
            Set<String> known = baseline.get(entry.getKey());
            Set<String> newImports = new TreeSet<>(entry.getValue());
            if (known != null) {
                newImports.removeAll(known);
            }
            if (!newImports.isEmpty()) {
                added.put(entry.getKey(), newImports);
            }
        }

        Map<String, Set<String>> stale = new TreeMap<>();
        for (Map.Entry<String, Set<String>> entry : baseline.entrySet()) {
            Set<String> currentImports =
                    current.getOrDefault(entry.getKey(), Collections.emptySet());
            Set<String> removed = new TreeSet<>(entry.getValue());
            removed.removeAll(currentImports);
            if (!removed.isEmpty()) {
                stale.put(entry.getKey(), removed);
            }
        }

        Assertions.assertTrue(
                added.isEmpty(),
                "A business module imported Hazelcast outside the G1 baseline. Put the code behind"
                        + " a control-plane interface in an implementation module instead:\n"
                        + describe(added));
        Assertions.assertTrue(
                stale.isEmpty(),
                "These baseline entries no longer match the sources; remove or shrink them in "
                        + "seatunnel-ci-tools/src/test/resources/hazelcast-import-baseline.tsv:\n"
                        + describe(stale));
    }

    private static Map<String, Set<String>> scan(Path repositoryRoot) throws IOException {
        Map<String, Set<String>> imports = new TreeMap<>();
        for (String module : BUSINESS_MODULES) {
            Path sourceRoot = repositoryRoot.resolve(module).resolve("src/main/java");
            if (!Files.isDirectory(sourceRoot)) {
                continue;
            }
            try (Stream<Path> paths = Files.walk(sourceRoot)) {
                paths.filter(path -> path.toString().endsWith(".java"))
                        .forEach(
                                path -> {
                                    Set<String> types = new TreeSet<>();
                                    try (BufferedReader reader =
                                            Files.newBufferedReader(path, StandardCharsets.UTF_8)) {
                                        String line;
                                        while ((line = reader.readLine()) != null) {
                                            Matcher matcher = HAZELCAST_IMPORT.matcher(line);
                                            if (matcher.matches()) {
                                                types.add(matcher.group(1));
                                            }
                                        }
                                    } catch (IOException e) {
                                        throw new IllegalStateException("Cannot read " + path, e);
                                    }
                                    if (!types.isEmpty()) {
                                        imports.put(relative(repositoryRoot, path), types);
                                    }
                                });
            }
        }
        return imports;
    }

    private static Map<String, Set<String>> readBaseline() throws IOException {
        InputStream stream =
                HazelcastImportBoundaryTest.class.getResourceAsStream(BASELINE_RESOURCE);
        Assertions.assertNotNull(stream, "Missing " + BASELINE_RESOURCE);
        Map<String, Set<String>> baseline = new LinkedHashMap<>();
        try (BufferedReader reader =
                new BufferedReader(new InputStreamReader(stream, StandardCharsets.UTF_8))) {
            String line;
            while ((line = reader.readLine()) != null) {
                String value = line.trim();
                if (value.isEmpty() || value.startsWith("#")) {
                    continue;
                }
                String[] columns = value.split("\\t", -1);
                Assertions.assertEquals(2, columns.length, "Malformed baseline line: " + line);
                Set<String> types = new LinkedHashSet<>(Arrays.asList(columns[1].split(",")));
                baseline.put(columns[0], types);
            }
        }
        return baseline;
    }

    private static String describe(Map<String, Set<String>> violations) {
        StringBuilder message = new StringBuilder();
        for (Map.Entry<String, Set<String>> entry : violations.entrySet()) {
            message.append("  ").append(entry.getKey()).append(" -> ").append(entry.getValue());
            message.append(System.lineSeparator());
        }
        return message.toString();
    }

    private static String relative(Path repositoryRoot, Path path) {
        return repositoryRoot.relativize(path).toString().replace('\\', '/');
    }

    private static Path repositoryRoot() {
        Path candidate = Paths.get("").toAbsolutePath().normalize();
        for (int level = 0; level < 4 && candidate != null; level++) {
            if (Files.isDirectory(candidate.resolve("seatunnel-engine"))
                    && Files.isDirectory(candidate.resolve("seatunnel-ci-tools"))) {
                return candidate;
            }
            candidate = candidate.getParent();
        }
        throw new IllegalStateException(
                "Cannot locate the repository root from " + Paths.get("").toAbsolutePath());
    }
}
