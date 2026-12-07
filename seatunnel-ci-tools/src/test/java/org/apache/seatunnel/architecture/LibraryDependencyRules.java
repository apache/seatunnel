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

import com.tngtech.archunit.core.domain.Dependency;
import com.tngtech.archunit.core.domain.JavaClass;
import com.tngtech.archunit.core.domain.JavaClasses;
import com.tngtech.archunit.lang.ArchCondition;
import com.tngtech.archunit.lang.ConditionEvents;
import com.tngtech.archunit.lang.SimpleConditionEvent;

import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionStage;
import java.util.concurrent.Executor;

import static com.tngtech.archunit.base.DescribedPredicate.describe;
import static com.tngtech.archunit.lang.syntax.ArchRuleDefinition.classes;
import static com.tngtech.archunit.lang.syntax.ArchRuleDefinition.noClasses;

final class LibraryDependencyRules {
    private static final String[] UNSHADED = {
        "org.apache.commons.lang",
        "org.apache.commons.lang3",
        "com.google.common",
        "org.eclipse.jetty",
        "com.zaxxer.hikari",
        "org.codehaus.janino",
        "org.codehaus.commons"
    };
    private static final String JACKSON = "com.fasterxml.jackson";
    private static final String[] JACKSON_ADAPTERS = {
        "org.apache.seatunnel.format.compatible.debezium.json",
        "org.apache.seatunnel.format.compatible.kafka.connect.json",
        "org.apache.seatunnel.connectors.druid.sink",
        "org.apache.seatunnel.connectors.seatunnel.typesense.client"
    };

    /** Prevents instantiation of the static library dependency rules. */
    private LibraryDependencyRules() {}

    /** Rejects unshaded packages, allowing direct Jackson use only in the listed adapters. */
    private static boolean forbiddenLibrary(String origin, String target) {
        return under(target, UNSHADED)
                || (target.startsWith(JACKSON + ".") && !under(origin, JACKSON_ADAPTERS));
    }

    /** Matches package boundaries so an unrelated package with the same prefix is not flagged. */
    private static boolean under(String name, String[] packages) {
        for (String pkg : packages) {
            if (name.equals(pkg) || name.startsWith(pkg + ".")) {
                return true;
            }
        }
        return false;
    }

    /**
     * Checks bytecode for unshaded libraries and engine future calls without an explicit executor.
     */
    static void check(JavaClasses classes) {
        classes()
                .should(
                        new ArchCondition<JavaClass>("use relocated library types") {
                            /**
                             * Reports direct dependencies, including the component type of arrays.
                             */
                            @Override
                            public void check(JavaClass origin, ConditionEvents events) {
                                for (Dependency dependency :
                                        origin.getDirectDependenciesFromSelf()) {
                                    if (forbiddenLibrary(
                                            origin.getPackageName(),
                                            dependency
                                                    .getTargetClass()
                                                    .getBaseComponentType()
                                                    .getName())) {
                                        events.add(
                                                SimpleConditionEvent.violated(
                                                        dependency, dependency.getDescription()));
                                    }
                                }
                            }
                        })
                .because("SeaTunnel exposes these libraries under its shade prefix")
                .check(classes);
        noClasses()
                .that()
                .resideInAPackage("org.apache.seatunnel.engine..")
                .and()
                .resideOutsideOfPackage("org.apache.seatunnel.engine.e2e..")
                .should()
                .callMethodWhere(
                        describe(
                                "schedule asynchronous work on the JDK common pool",
                                call ->
                                        (call.getTargetOwner()
                                                                .isEquivalentTo(
                                                                        CompletableFuture.class)
                                                        || call.getTargetOwner()
                                                                .isEquivalentTo(
                                                                        CompletionStage.class))
                                                && call.getTarget().getName().endsWith("Async")
                                                && call.getTarget().getRawParameterTypes().stream()
                                                        .noneMatch(
                                                                type ->
                                                                        type.isEquivalentTo(
                                                                                Executor.class))))
                .because(
                        "engine tasks must use the engine executor or supply an executor explicitly")
                .allowEmptyShould(true)
                .check(classes);
    }
}
