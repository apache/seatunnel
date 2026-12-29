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

import com.tngtech.archunit.core.domain.JavaClasses;

import java.nio.file.Path;
import java.nio.file.Paths;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.Set;

import static com.tngtech.archunit.base.DescribedPredicate.describe;
import static com.tngtech.archunit.core.domain.JavaClass.Predicates.resideInAPackage;
import static com.tngtech.archunit.lang.syntax.ArchRuleDefinition.noClasses;

/** Defines which implementation packages each engine module may depend on. */
public final class EngineLayerRules {
    private static final String CORE = "org.apache.seatunnel.engine.core..";
    private static final String CLIENT = "org.apache.seatunnel.engine.client..";
    private static final String CONNECTORS = "org.apache.seatunnel.connectors..";
    private static final String SERVER = "org.apache.seatunnel.engine.server..";
    private static final String LAUNCHER = "org.apache.seatunnel.core.starter.seatunnel..";

    private static final Map<String, String[]> FORBIDDEN_PACKAGES = new LinkedHashMap<>();

    static {
        String[] contractForbidden = {
            CORE,
            CLIENT,
            SERVER,
            LAUNCHER,
            CONNECTORS,
            "org.apache.seatunnel.engine.common..",
            "org.apache.seatunnel.engine.checkpoint.storage.localfile..",
            "org.apache.seatunnel.engine.checkpoint.storage.hdfs..",
            "org.apache.seatunnel.engine.imap.storage.file..",
            "com.hazelcast.."
        };
        FORBIDDEN_PACKAGES.put(
                "seatunnel-engine-common",
                new String[] {CORE, CLIENT, SERVER, LAUNCHER, CONNECTORS});
        FORBIDDEN_PACKAGES.put(
                "seatunnel-engine-core", new String[] {CLIENT, SERVER, LAUNCHER, CONNECTORS});
        FORBIDDEN_PACKAGES.put(
                "seatunnel-engine-client", new String[] {SERVER, LAUNCHER, CONNECTORS});
        FORBIDDEN_PACKAGES.put(
                "seatunnel-engine-server", new String[] {CLIENT, LAUNCHER, CONNECTORS});
        FORBIDDEN_PACKAGES.put("seatunnel-engine-serializer/serializer-api", contractForbidden);
        FORBIDDEN_PACKAGES.put(
                "seatunnel-engine-serializer/serializer-protobuf", contractForbidden);
        FORBIDDEN_PACKAGES.put(
                "seatunnel-engine-storage/checkpoint-storage-api", contractForbidden);
        FORBIDDEN_PACKAGES.put("seatunnel-engine-storage/imap-storage-api", contractForbidden);
    }

    private EngineLayerRules() {}

    public static Set<String> modules() {
        return Collections.unmodifiableSet(FORBIDDEN_PACKAGES.keySet());
    }

    /** Checks only the callers owned by this module, with types resolved across the engine. */
    public static void check(String module, Path output, JavaClasses engine) {
        JavaClasses origins =
                engine.that(
                        describe(
                                "are compiled in " + Paths.get(module).getFileName(),
                                type ->
                                        Paths.get(type.getSource().get().getUri())
                                                .startsWith(output)));
        LibraryDependencyRules.check(origins);
        LibraryDependencyRules.checkAsyncCalls(
                origins.that(resideInAPackage("org.apache.seatunnel.engine..")));
        noClasses()
                .should()
                .dependOnClassesThat()
                .resideInAnyPackage(FORBIDDEN_PACKAGES.get(module))
                .because("engine components must not depend on higher layers or implementations")
                .check(origins);
    }
}
