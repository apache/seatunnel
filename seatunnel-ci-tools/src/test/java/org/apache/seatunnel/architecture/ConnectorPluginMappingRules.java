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

import org.objectweb.asm.ClassReader;
import org.objectweb.asm.Opcodes;
import org.objectweb.asm.tree.AbstractInsnNode;
import org.objectweb.asm.tree.ClassNode;
import org.objectweb.asm.tree.FieldInsnNode;
import org.objectweb.asm.tree.LdcInsnNode;
import org.objectweb.asm.tree.MethodInsnNode;
import org.objectweb.asm.tree.MethodNode;

import com.github.javaparser.StaticJavaParser;
import com.github.javaparser.ast.body.EnumConstantDeclaration;
import com.github.javaparser.ast.body.EnumDeclaration;
import com.tngtech.archunit.core.domain.JavaClass;
import com.tngtech.archunit.core.domain.JavaMethod;
import com.tngtech.archunit.core.domain.JavaModifier;

import javax.xml.xpath.XPathFactory;

import java.io.IOException;
import java.io.InputStream;
import java.io.Reader;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Optional;
import java.util.Properties;
import java.util.TreeMap;
import java.util.stream.Collectors;
import java.util.stream.Stream;

import static org.junit.jupiter.api.Assertions.assertTrue;

/** Checks plugin discovery mappings against the registered factories and their Maven artifacts. */
final class ConnectorPluginMappingRules {
    private static final String FACTORY_IDENTIFIER = "factoryIdentifier";
    private static final String STRING_GETTER = "()Ljava/lang/String;";
    private static final String FILE_SYSTEM_TYPE =
            "org/apache/seatunnel/connectors/seatunnel/file/config/FileSystemType";

    /** Prevents instantiation of the static mapping rules. */
    private ConnectorPluginMappingRules() {}

    /**
     * Requires a mapping for every registered Source/Sink and rejects stale or misrouted entries.
     */
    static void check(Path repository, Map<Path, List<JavaClass>> factoriesByModule)
            throws Exception {
        Map<String, String> fileSystemNames = fileSystemNames(repository);
        Map<String, String> expected = new TreeMap<>();
        for (Map.Entry<Path, List<JavaClass>> entry : factoriesByModule.entrySet()) {
            String artifact = artifactId(entry.getKey());
            for (JavaClass factory : entry.getValue()) {
                List<Role> roles =
                        Arrays.stream(Role.values())
                                .filter(role -> factory.isAssignableTo(role.factoryType))
                                .collect(Collectors.toList());
                if (roles.isEmpty()) {
                    continue;
                }
                String identifier = factoryIdentifier(factory, fileSystemNames);
                for (Role role : roles) {
                    String key = role.mappingKey(identifier);
                    String previous = expected.putIfAbsent(key, artifact);
                    assertTrue(
                            previous == null,
                            () ->
                                    key
                                            + " is declared by factories in "
                                            + previous
                                            + " and "
                                            + artifact);
                }
            }
        }

        Path mappings = repository.resolve("plugin-mapping.properties");
        List<String> errors = mappingErrors(expected, readMappings(mappings));
        assertTrue(errors.isEmpty(), () -> mappings + "\n" + String.join("\n", errors));
    }

    /** Compares by role and identifier, not just by the set of artifacts present in the file. */
    static List<String> mappingErrors(Map<String, String> expected, Map<String, String> actual) {
        List<String> errors = new ArrayList<>();
        expected.forEach(
                (key, artifact) -> {
                    String mapped = actual.get(key);
                    if (mapped == null) {
                        errors.add("Missing mapping " + key + " = " + artifact);
                    } else if (!artifact.equals(mapped)) {
                        errors.add(key + " maps to " + mapped + " but belongs to " + artifact);
                    }
                });
        for (String key : actual.keySet()) {
            if (!expected.containsKey(key)) {
                errors.add("No registered factory for mapping " + key);
            }
        }
        return errors;
    }

    /** Reads the module's own Maven coordinate instead of assuming its directory name. */
    private static String artifactId(Path module) throws Exception {
        Path pom = module.resolve("pom.xml");
        String id =
                XPathFactory.newInstance()
                        .newXPath()
                        .evaluate("/project/artifactId", RootPom.read(pom));
        assertTrue(!id.trim().isEmpty(), () -> "Missing project artifactId in " + pom);
        return id.trim();
    }

    /** Normalizes lookup keys the same way plugin discovery treats identifiers. */
    private static Map<String, String> readMappings(Path path) throws IOException {
        Properties entries = new Properties();
        try (Reader reader = Files.newBufferedReader(path)) {
            entries.load(reader);
        }
        Map<String, String> normalized = new TreeMap<>();
        for (String key : entries.stringPropertyNames()) {
            normalized.put(key.toLowerCase(Locale.ROOT), entries.getProperty(key));
        }
        return normalized;
    }

    /** Reads the canonical file connector names from the shared enum without loading it. */
    private static Map<String, String> fileSystemNames(Path repository) throws IOException {
        Path source =
                repository
                        .resolve(
                                "seatunnel-connectors-v2/connector-file/connector-file-base/src/main/java")
                        .resolve(FILE_SYSTEM_TYPE + ".java");
        EnumDeclaration type =
                StaticJavaParser.parse(source)
                        .getEnumByName("FileSystemType")
                        .orElseThrow(
                                () ->
                                        new IllegalStateException(
                                                "Missing FileSystemType in " + source));
        return type.getEntries().stream()
                .collect(
                        Collectors.toMap(
                                EnumConstantDeclaration::getNameAsString,
                                entry -> entry.getArgument(0).asStringLiteralExpr().asString()));
    }

    /** Reads a constant identifier or a shared file-system name without instantiating a factory. */
    private static String factoryIdentifier(JavaClass factory, Map<String, String> fileSystemNames)
            throws IOException {
        JavaMethod method =
                Stream.concat(
                                factory.getClassHierarchy().stream(),
                                factory.getAllRawInterfaces().stream())
                        .map(type -> type.tryGetMethod(FACTORY_IDENTIFIER))
                        .filter(Optional::isPresent)
                        .map(Optional::get)
                        .filter(
                                candidate ->
                                        !candidate.getModifiers().contains(JavaModifier.ABSTRACT))
                        .findFirst()
                        .orElseThrow(
                                () ->
                                        new IllegalStateException(
                                                "No factoryIdentifier in " + factory.getName()));
        ClassNode owner = new ClassNode(Opcodes.ASM9);
        try (InputStream bytes =
                method.getOwner()
                        .getSource()
                        .orElseThrow(() -> new IllegalStateException("No bytecode for " + method))
                        .getUri()
                        .toURL()
                        .openStream()) {
            new ClassReader(bytes).accept(owner, ClassReader.SKIP_DEBUG | ClassReader.SKIP_FRAMES);
        }
        MethodNode identifier =
                owner.methods.stream()
                        .filter(
                                candidate ->
                                        candidate.name.equals(FACTORY_IDENTIFIER)
                                                && candidate.desc.equals(STRING_GETTER))
                        .findFirst()
                        .orElseThrow(() -> new IllegalStateException("No bytecode for " + method));
        AbstractInsnNode[] code =
                Arrays.stream(identifier.instructions.toArray())
                        .filter(instruction -> instruction.getOpcode() >= 0)
                        .toArray(AbstractInsnNode[]::new);
        if (code.length == 2
                && code[0] instanceof LdcInsnNode
                && code[1].getOpcode() == Opcodes.ARETURN) {
            Object literal = ((LdcInsnNode) code[0]).cst;
            if (literal instanceof String) {
                return (String) literal;
            }
        }
        if (code.length == 3
                && code[0] instanceof FieldInsnNode
                && code[1] instanceof MethodInsnNode
                && code[2].getOpcode() == Opcodes.ARETURN) {
            FieldInsnNode field = (FieldInsnNode) code[0];
            MethodInsnNode getter = (MethodInsnNode) code[1];
            if (field.getOpcode() == Opcodes.GETSTATIC
                    && field.owner.equals(FILE_SYSTEM_TYPE)
                    && getter.getOpcode() == Opcodes.INVOKEVIRTUAL
                    && getter.owner.equals(FILE_SYSTEM_TYPE)
                    && getter.name.equals("getFileSystemPluginName")
                    && getter.desc.equals(STRING_GETTER)) {
                String name = fileSystemNames.get(field.name);
                if (name != null) {
                    return name;
                }
            }
        }
        throw new IllegalStateException(
                "Cannot resolve the mapped identifier of "
                        + factory.getName()
                        + " from its compiled factoryIdentifier() without loading the connector");
    }

    /** Distinguishes the two independently discoverable roles a connector can publish. */
    private enum Role {
        SOURCE("org.apache.seatunnel.api.table.factory.TableSourceFactory"),
        SINK("org.apache.seatunnel.api.table.factory.TableSinkFactory");

        private final String factoryType;

        /** Associates a registry role with the factory type that advertises it. */
        Role(String factoryType) {
            this.factoryType = factoryType;
        }

        /** Builds the case-insensitive lookup key for one advertised role and name. */
        String mappingKey(String identifier) {
            return ("seatunnel." + name() + "." + identifier).toLowerCase(Locale.ROOT);
        }
    }
}
