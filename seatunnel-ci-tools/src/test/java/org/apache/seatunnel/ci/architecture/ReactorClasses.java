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

package org.apache.seatunnel.ci.architecture;

import org.w3c.dom.NodeList;

import com.tngtech.archunit.core.domain.JavaClass;

import javax.xml.parsers.DocumentBuilder;
import javax.xml.parsers.DocumentBuilderFactory;
import javax.xml.xpath.XPath;
import javax.xml.xpath.XPathConstants;
import javax.xml.xpath.XPathFactory;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.util.ArrayList;
import java.util.List;
import java.util.Objects;
import java.util.Set;
import java.util.stream.Collectors;
import java.util.stream.Stream;

import static org.junit.jupiter.api.Assertions.assertTrue;

/** The production and test source sets built by the CI and benchmark Maven profiles. */
final class ReactorClasses {
    final Path output;
    final boolean production;
    private final Set<String> sourceFiles;

    private ReactorClasses(Path output, boolean production, Set<String> sourceFiles) {
        this.output = output;
        this.production = production;
        this.sourceFiles = sourceFiles;
    }

    /** Read the reactor independently of target directories so a missing build cannot pass. */
    static List<ReactorClasses> read() throws Exception {
        DocumentBuilderFactory factory = DocumentBuilderFactory.newInstance();
        factory.setFeature("http://apache.org/xml/features/disallow-doctype-decl", true);
        List<ReactorClasses> result = new ArrayList<>();
        collect(
                root(),
                factory.newDocumentBuilder(),
                XPathFactory.newInstance().newXPath(),
                result);
        return result;
    }

    static Path root() {
        return Paths.get(
                        Objects.requireNonNull(
                                System.getProperty("architecture.repoRoot"),
                                "Missing architecture.repoRoot"))
                .toAbsolutePath()
                .normalize();
    }

    private static void collect(
            Path module, DocumentBuilder xml, XPath xpath, List<ReactorClasses> result)
            throws Exception {
        add(module, true, result);
        add(module, false, result);
        NodeList children =
                (NodeList)
                        xpath.evaluate(
                                "/project/modules/module | /project/profiles/profile[id='ci' or id='benchmark']/modules/module",
                                xml.parse(module.resolve("pom.xml").toFile()),
                                XPathConstants.NODESET);
        for (int i = 0; i < children.getLength(); i++) {
            collect(module.resolve(children.item(i).getTextContent().trim()), xml, xpath, result);
        }
    }

    private static void add(Path module, boolean production, List<ReactorClasses> result)
            throws IOException {
        Path sources = module.resolve(production ? "src/main/java" : "src/test/java");
        if (!Files.isDirectory(sources)) {
            return;
        }
        Set<String> names;
        try (Stream<Path> files = Files.walk(sources)) {
            names =
                    files.filter(path -> path.toString().endsWith(".java"))
                            .filter(path -> !path.endsWith("package-info.java"))
                            .filter(path -> !generatedProtobuf(path))
                            .map(path -> path.getFileName().toString())
                            .collect(Collectors.toSet());
        }
        if (!names.isEmpty()) {
            Path output = module.resolve(production ? "target/classes" : "target/test-classes");
            assertTrue(
                    Files.isDirectory(output),
                    () -> "Missing compiled classes for " + sources + ": " + output);
            try (Stream<Path> classes = Files.walk(output)) {
                assertTrue(
                        classes.anyMatch(path -> path.toString().endsWith(".class")),
                        () -> "No compiled classes in " + output);
            }
            result.add(new ReactorClasses(output, production, names));
        }
    }

    static boolean generatedProtobuf(Path file) {
        for (Path part : file) {
            if (part.toString().equals("proto")) {
                try (Stream<String> lines = Files.lines(file)) {
                    return lines.limit(200)
                            .anyMatch(line -> line.contains("@@protoc_insertion_point"));
                } catch (IOException e) {
                    throw new UncheckedIOException(e);
                }
            }
        }
        return false;
    }

    boolean owns(JavaClass type) {
        return sourceFiles.contains(type.getSourceCodeLocation().getSourceFileName());
    }
}
