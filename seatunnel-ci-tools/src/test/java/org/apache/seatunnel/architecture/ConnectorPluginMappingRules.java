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

import com.tngtech.archunit.core.domain.JavaClass;

import javax.xml.xpath.XPathFactory;

import java.io.File;
import java.io.IOException;
import java.io.Reader;
import java.lang.reflect.Method;
import java.net.URL;
import java.net.URLClassLoader;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Properties;
import java.util.TreeMap;
import java.util.regex.Pattern;
import java.util.stream.Collectors;

import static org.junit.jupiter.api.Assertions.assertTrue;

/** Checks plugin discovery mappings against the registered factories and their Maven artifacts. */
final class ConnectorPluginMappingRules {
    private static final String FACTORY = "org.apache.seatunnel.api.table.factory.Factory";

    /** Prevents instantiation of the static mapping rules. */
    private ConnectorPluginMappingRules() {}

    /**
     * Requires a mapping for every registered Source/Sink and rejects stale or misrouted entries.
     */
    static void check(Path repository, Map<Path, List<JavaClass>> factoriesByModule)
            throws Exception {
        Map<String, String> expected = new TreeMap<>();
        for (Map.Entry<Path, List<JavaClass>> entry : factoriesByModule.entrySet()) {
            Path module = entry.getKey();
            String artifact = artifactId(module);
            try (URLClassLoader loader = connectorClassLoader(module)) {
                Method identifier = loader.loadClass(FACTORY).getMethod("factoryIdentifier");
                for (JavaClass factory : entry.getValue()) {
                    List<Role> roles =
                            Arrays.stream(Role.values())
                                    .filter(role -> factory.isAssignableTo(role.factoryType))
                                    .collect(Collectors.toList());
                    if (roles.isEmpty()) {
                        continue;
                    }
                    String name = factoryIdentifier(loader, identifier, factory.getName());
                    for (Role role : roles) {
                        String key = role.mappingKey(name);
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

    /** Uses the producing module's classpath so connector dependency versions stay isolated. */
    private static URLClassLoader connectorClassLoader(Path module) throws IOException {
        Path target = module.resolve("target");
        Path classpath = target.resolve("factory-classpath.txt");
        assertTrue(
                Files.isRegularFile(classpath),
                () -> "Missing " + classpath + ". Package the connector modules first.");
        String dependencies =
                new String(Files.readAllBytes(classpath), StandardCharsets.UTF_8).trim();
        List<URL> urls = new ArrayList<>();
        urls.add(target.resolve("classes").toUri().toURL());
        for (String entry : dependencies.split(Pattern.quote(File.pathSeparator))) {
            urls.add(Paths.get(entry).toUri().toURL());
        }
        return new URLClassLoader(
                urls.toArray(new URL[0]), ClassLoader.getSystemClassLoader().getParent());
    }

    /** Invokes the SPI with the connector's context class loader, as plugin discovery does. */
    static String factoryIdentifier(ClassLoader loader, Method identifier, String provider) {
        Thread thread = Thread.currentThread();
        ClassLoader previous = thread.getContextClassLoader();
        try {
            thread.setContextClassLoader(loader);
            Object factory = loader.loadClass(provider).getConstructor().newInstance();
            return (String) identifier.invoke(factory);
        } catch (ReflectiveOperationException | LinkageError e) {
            throw new IllegalStateException("Cannot read factoryIdentifier() from " + provider, e);
        } finally {
            thread.setContextClassLoader(previous);
        }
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
