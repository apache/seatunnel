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

package org.apache.seatunnel.architecture.rules;

import com.tngtech.archunit.core.domain.JavaClass;
import com.tngtech.archunit.core.domain.JavaClasses;
import com.tngtech.archunit.core.domain.JavaModifier;

import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.stream.Collectors;

import static org.junit.jupiter.api.Assertions.assertTrue;

/** Verifies both directions of the compiled Factory SPI registration. */
public final class FactoryRegistrationRules {
    public static final String FACTORY = "org.apache.seatunnel.api.table.factory.Factory";

    private FactoryRegistrationRules() {}

    /** Validates registration and provider ownership against each module's own compiled output. */
    public static void check(
            Path repository,
            JavaClasses types,
            Map<Path, Set<String>> registrations,
            String factoryType,
            Set<String> exemptions) {
        List<JavaClass> factories =
                types.stream()
                        .filter(type -> isConcrete(type) && type.isAssignableTo(factoryType))
                        .collect(Collectors.toList());
        assertTrue(!factories.isEmpty(), "No " + factoryType + " implementations found");

        List<String> violations = new ArrayList<>();
        registrations.forEach(
                (output, providers) -> {
                    Path services = repository.relativize(serviceFile(output));
                    for (JavaClass factory : factories) {
                        String name = factory.getName();
                        if (ownsClass(output, name)
                                && !providers.contains(name)
                                && !exemptions.contains(name)) {
                            violations.add(services + " is missing " + name);
                        }
                    }
                    for (String provider : providers) {
                        if (!ownsClass(output, provider)
                                || !types.contain(provider)
                                || !isServiceProvider(types.get(provider), factoryType)) {
                            violations.add(
                                    services
                                            + " registers a missing or invalid factory "
                                            + provider);
                        }
                    }
                });
        assertTrue(violations.isEmpty(), () -> String.join("\n", violations));
    }

    /** Returns the Factory SPI descriptor for a module's compiled output. */
    public static Path serviceFile(Path output) {
        return output.resolve("META-INF/services").resolve(FACTORY);
    }

    private static boolean ownsClass(Path output, String className) {
        return Files.isRegularFile(output.resolve(className.replace('.', '/') + ".class"));
    }

    private static boolean isServiceProvider(JavaClass type, String factoryType) {
        return isConcrete(type)
                && type.isAssignableTo(factoryType)
                && type.getModifiers().contains(JavaModifier.PUBLIC)
                && type.getConstructors().stream()
                        .anyMatch(
                                constructor ->
                                        constructor.getModifiers().contains(JavaModifier.PUBLIC)
                                                && constructor.getRawParameterTypes().isEmpty());
    }

    private static boolean isConcrete(JavaClass type) {
        return !type.isInterface() && !type.getModifiers().contains(JavaModifier.ABSTRACT);
    }
}
