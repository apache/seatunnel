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

import com.tngtech.archunit.core.domain.Dependency;
import com.tngtech.archunit.core.domain.JavaClass;
import com.tngtech.archunit.core.domain.JavaClasses;
import com.tngtech.archunit.core.domain.JavaMethodCall;
import com.tngtech.archunit.lang.ArchCondition;
import com.tngtech.archunit.lang.ConditionEvents;
import com.tngtech.archunit.lang.SimpleConditionEvent;

import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionStage;
import java.util.concurrent.Executor;

import static com.tngtech.archunit.base.DescribedPredicate.describe;
import static com.tngtech.archunit.lang.syntax.ArchRuleDefinition.classes;
import static com.tngtech.archunit.lang.syntax.ArchRuleDefinition.noClasses;

public final class LibraryDependencyRules {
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

    /** Checks production bytecode for unshaded libraries. */
    public static void check(JavaClasses classes) {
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
    }

    /** Checks the resolved method so inherited JDK overloads are subject to the same rule. */
    public static void checkAsyncCalls(JavaClasses origins) {
        noClasses()
                .should()
                .callMethodWhere(
                        describe(
                                "schedule asynchronous work on the JDK common pool",
                                LibraryDependencyRules::usesImplicitExecutor))
                .because(
                        "engine tasks must use the engine executor or supply an executor explicitly")
                .check(origins);
    }

    private static boolean usesImplicitExecutor(JavaMethodCall call) {
        if (!call.getTarget().getName().endsWith("Async")
                || call.getTarget().getRawParameterTypes().stream()
                        .anyMatch(type -> type.isEquivalentTo(Executor.class))) {
            return false;
        }
        JavaClass owner = call.getTargetOwner();
        if (!owner.isAssignableTo(CompletableFuture.class)
                && !owner.isAssignableTo(CompletionStage.class)) {
            return false;
        }
        // JDK types can be stubs in the production import. A project override is imported
        // together with its callers and its own calls are checked independently.
        return call.getTarget()
                .resolveMember()
                .map(
                        method ->
                                method.getOwner().isEquivalentTo(CompletableFuture.class)
                                        || method.getOwner().isEquivalentTo(CompletionStage.class))
                .orElse(true);
    }
}
