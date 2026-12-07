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

import org.apache.seatunnel.architecture.rules.FactoryRegistrationRules;

import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;

import com.tngtech.archunit.core.domain.JavaClasses;

import java.io.IOException;
import java.nio.file.Path;
import java.util.Collections;
import java.util.Set;

import static org.apache.seatunnel.utils.ArchitectureClasses.importClasses;
import static org.apache.seatunnel.utils.ArchitectureClasses.productionOutput;
import static org.apache.seatunnel.utils.ArchitectureClasses.repositoryRoot;
import static org.junit.jupiter.api.Assertions.assertTrue;

@Tag("architecture")
class TransformArchitectureTest {

    /**
     * Matches compiled Transform factories and Factory SPI entries in both directions and rejects
     * legacy Transform service entries.
     *
     * @throws IOException if a Transform service descriptor cannot be read
     */
    @Test
    void compiledTransformFactoriesMatchRegistration() throws IOException {
        Path output = productionOutput("seatunnel-transforms-v2");
        Path api = productionOutput("seatunnel-api");
        JavaClasses types = importClasses(api, output);
        FactoryRegistrationRules.check(
                repositoryRoot(),
                types,
                Collections.singletonMap(
                        output,
                        PluginFactorySpecificationTest.readProviders(
                                FactoryRegistrationRules.serviceFile(output))),
                "org.apache.seatunnel.api.table.factory.TableTransformFactory",
                Collections.emptySet());
        Set<String> legacy =
                PluginFactorySpecificationTest.readProviders(
                        output.resolve(
                                "META-INF/services/org.apache.seatunnel.api.transform.SeaTunnelTransform"));
        assertTrue(
                legacy.isEmpty(), () -> "Transform providers must use the Factory SPI: " + legacy);
    }
}
