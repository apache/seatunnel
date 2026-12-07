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

import com.tngtech.archunit.ArchConfiguration;
import com.tngtech.archunit.core.domain.JavaClasses;
import com.tngtech.archunit.core.importer.ClassFileImporter;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.util.Arrays;
import java.util.stream.Stream;

import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

/** Imports selected Maven outputs without resolving types against the CI tool's classpath. */
final class ArchitectureClasses {
    /** Prevents instantiation of the static bytecode-import helpers. */
    private ArchitectureClasses() {}

    /** Resolves module paths independently of Surefire's working directory. */
    static Path repositoryRoot() {
        String repository = System.getProperty("architecture.repoRoot");
        assertNotNull(repository, "Set architecture.repoRoot to the repository root");
        return Paths.get(repository).toAbsolutePath().normalize();
    }

    /** Rejects missing or empty production outputs so an unbuilt module cannot pass a rule. */
    static Path productionOutput(String module) {
        Path output = repositoryRoot().resolve(module).resolve("target/classes");
        assertTrue(Files.isDirectory(output), () -> "Missing compiled classes: " + output);
        try (Stream<Path> entries = Files.walk(output)) {
            assertTrue(
                    entries.anyMatch(ArchitectureClasses::isClassFile),
                    () -> "No compiled production classes in " + output);
        } catch (IOException e) {
            throw new UncheckedIOException("Cannot read " + output, e);
        }
        return output;
    }

    /** Counts real classes without letting package or module metadata satisfy the output check. */
    private static boolean isClassFile(Path path) {
        String name = path.getFileName().toString();
        return Files.isRegularFile(path)
                && name.endsWith(".class")
                && !name.equals("package-info.class")
                && !name.equals("module-info.class");
    }

    /**
     * Imports the supplied outputs together without looking up dependencies on the test classpath.
     */
    static JavaClasses importClasses(Path... paths) {
        JavaClasses classes =
                ArchConfiguration.withThreadLocalScope(
                        configuration -> {
                            configuration.setResolveMissingDependenciesFromClassPath(false);
                            return new ClassFileImporter().importPaths(Arrays.asList(paths));
                        });
        assertTrue(
                classes.stream()
                        .anyMatch(
                                type ->
                                        !type.getSimpleName().equals("package-info")
                                                && !type.getSimpleName().equals("module-info")),
                () -> "No production bytecode could be imported from " + Arrays.toString(paths));
        return classes;
    }
}
