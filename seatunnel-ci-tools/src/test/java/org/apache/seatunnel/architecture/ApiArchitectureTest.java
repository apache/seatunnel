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

import org.apache.seatunnel.architecture.rules.LibraryDependencyRules;
import org.apache.seatunnel.architecture.rules.MultiTableSinkRules;

import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;

import com.tngtech.archunit.core.domain.JavaClasses;

import static com.tngtech.archunit.lang.syntax.ArchRuleDefinition.fields;
import static com.tngtech.archunit.lang.syntax.ArchRuleDefinition.noClasses;
import static org.apache.seatunnel.utils.ArchitectureClasses.importClasses;
import static org.apache.seatunnel.utils.ArchitectureClasses.productionOutput;

/** Checks public API isolation and the declaration of shared configuration options. */
@Tag("architecture")
class ApiArchitectureTest {
    private static final String OPTION = "org.apache.seatunnel.api.configuration.Option";

    /** Rejects API dependencies on engine, connector, starter or Hazelcast implementation types. */
    @Test
    void apiDoesNotDependOnEngineOrConnectorImplementations() {
        JavaClasses api = apiClasses();
        noClasses()
                .should()
                .dependOnClassesThat()
                .resideInAnyPackage(
                        "org.apache.seatunnel.engine..",
                        "org.apache.seatunnel.connectors..",
                        "org.apache.seatunnel.core.starter..",
                        "com.hazelcast..")
                .because("the API is shared between execution engines")
                .check(api);
        LibraryDependencyRules.check(api);
    }

    /** Adding an interface changes the capabilities advertised by the multi-table sink wrapper. */
    @Test
    void newMultiTableSinkInterfacesRequireDevListDiscussion() {
        MultiTableSinkRules.check(apiClasses());
    }

    /** Requires shared Options to be public and static, and multi-table Options to be final. */
    @Test
    void sharedOptionsArePublicStaticAndMultiTableOptionsAreFinal() {
        JavaClasses api = apiClasses();
        fields().that()
                .areDeclaredInClassesThat()
                .resideInAPackage("org.apache.seatunnel.api.options..")
                .and()
                .haveRawType(OPTION)
                .should()
                .bePublic()
                .andShould()
                .beStatic()
                .check(api);

        fields().that()
                .areDeclaredIn("org.apache.seatunnel.api.options.MultiTableCommonOptions")
                .and()
                .haveRawType(OPTION)
                .should()
                .beFinal()
                .because("multi-table option definitions are shared across connectors")
                .check(api);
    }

    /** Limits the rules to compiled production classes owned by the API module. */
    private static JavaClasses apiClasses() {
        return importClasses(productionOutput("seatunnel-api"));
    }
}
