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

import java.io.BufferedReader;
import java.io.Reader;
import java.lang.reflect.Method;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.util.HashSet;
import java.util.Locale;
import java.util.Properties;
import java.util.Set;
import java.util.TreeSet;

/** Checks only the providers owned by the current connector, on its own module classpath. */
public final class ConnectorFactoryMappings {
    private static final String FACTORY_PACKAGE = "org.apache.seatunnel.api.table.factory.";
    private static final String FACTORY = FACTORY_PACKAGE + "Factory";

    private ConnectorFactoryMappings() {}

    /**
     * Runs inside the Maven module with the repository root and project artifactId as arguments.
     */
    public static void main(String[] args) throws Exception {
        Path repository = Paths.get(args[0]).toRealPath();
        Path module = Paths.get("").toRealPath();
        if (!module.startsWith(repository.resolve("seatunnel-connectors-v2"))
                || !Files.isDirectory(module.resolve("src/main/java"))) {
            return;
        }

        Properties mappings = new Properties();
        Path mappingsFile = repository.resolve("plugin-mapping.properties");
        try (Reader reader = Files.newBufferedReader(mappingsFile)) {
            mappings.load(reader);
        }

        Set<String> actual = new HashSet<>();
        Path services = module.resolve("target/classes/META-INF/services").resolve(FACTORY);
        if (Files.isRegularFile(services)) {
            readProviders(services, actual);
        }
        checkMappings(args[1], mappings, actual);
    }

    /** Checks both directions, so swapping names between two registered artifacts fails. */
    static void checkMappings(String artifact, Properties mappings, Set<String> actual) {
        Set<String> expected = new HashSet<>();
        for (String key : mappings.stringPropertyNames()) {
            if (artifact.equals(mappings.getProperty(key))) {
                expected.add(key.toLowerCase(Locale.ROOT));
            }
        }
        if (!actual.equals(expected)) {
            Set<String> missing = new TreeSet<>(actual);
            missing.removeAll(expected);
            Set<String> stale = new TreeSet<>(expected);
            stale.removeAll(actual);
            throw new IllegalStateException(
                    artifact + ": missing mappings " + missing + ", stale mappings " + stale);
        }
    }

    private static void readProviders(Path services, Set<String> actual) throws Exception {
        Class<?> source = Class.forName(FACTORY_PACKAGE + "TableSourceFactory");
        Class<?> sink = Class.forName(FACTORY_PACKAGE + "TableSinkFactory");
        Method identifier = Class.forName(FACTORY).getMethod("factoryIdentifier");
        Set<String> providers = new HashSet<>();
        try (BufferedReader reader = Files.newBufferedReader(services)) {
            for (String line; (line = reader.readLine()) != null; ) {
                String name = line.split("#", 2)[0].trim();
                if (name.isEmpty() || !providers.add(name)) {
                    continue;
                }
                Class<?> provider =
                        Class.forName(name, false, ConnectorFactoryMappings.class.getClassLoader());
                boolean isSource = source.isAssignableFrom(provider);
                boolean isSink = sink.isAssignableFrom(provider);
                if (isSource || isSink) {
                    String id = (String) identifier.invoke(provider.getConstructor().newInstance());
                    if (isSource) {
                        addMapping(actual, "source", id, name);
                    }
                    if (isSink) {
                        addMapping(actual, "sink", id, name);
                    }
                }
            }
        }
    }

    private static void addMapping(Set<String> mappings, String role, String id, String provider) {
        String key = "seatunnel." + role + "." + id.toLowerCase(Locale.ROOT);
        if (!mappings.add(key)) {
            throw new IllegalStateException(provider + " duplicates factory mapping " + key);
        }
    }
}
