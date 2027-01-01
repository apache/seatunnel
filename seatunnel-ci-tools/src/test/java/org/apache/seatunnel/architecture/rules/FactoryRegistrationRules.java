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
import java.util.Optional;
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
                            violations.add(
                                    "Factory SPI descriptor "
                                            + services
                                            + " is missing "
                                            + name
                                            + ". Add @AutoService(Factory.class) to the provider"
                                            + " or register it in src/main/resources/META-INF/services/"
                                            + FACTORY
                                            + ".");
                        }
                    }
                    for (String provider : providers) {
                        invalidProviderReason(output, types, provider, factoryType)
                                .ifPresent(
                                        reason ->
                                                violations.add(
                                                        "Factory SPI descriptor "
                                                                + services
                                                                + " registers "
                                                                + provider
                                                                + ". "
                                                                + reason));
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

    /** Describes the first provider requirement that the service entry fails. */
    private static Optional<String> invalidProviderReason(
            Path output, JavaClasses types, String provider, String factoryType) {
        if (!ownsClass(output, provider)) {
            return Optional.of(
                    "The provider class is missing from this module's compiled output."
                            + " Register it in the module that compiles it or remove the stale entry.");
        }
        if (!types.contain(provider)) {
            return Optional.of("The provider class could not be imported for the SPI check.");
        }
        JavaClass type = types.get(provider);
        if (!isConcrete(type)) {
            return Optional.of("The provider must be a concrete class.");
        }
        if (!type.isAssignableTo(factoryType)) {
            return Optional.of("The provider must implement " + factoryType + ".");
        }
        if (!type.getModifiers().contains(JavaModifier.PUBLIC)) {
            return Optional.of("The provider class must be public.");
        }
        boolean hasPublicConstructor =
                type.getConstructors().stream()
                        .anyMatch(
                                constructor ->
                                        constructor.getModifiers().contains(JavaModifier.PUBLIC)
                                                && constructor.getRawParameterTypes().isEmpty());
        return hasPublicConstructor
                ? Optional.empty()
                : Optional.of("The provider must have a public no-argument constructor.");
    }

    private static boolean isConcrete(JavaClass type) {
        return !type.isInterface() && !type.getModifiers().contains(JavaModifier.ABSTRACT);
    }
}
