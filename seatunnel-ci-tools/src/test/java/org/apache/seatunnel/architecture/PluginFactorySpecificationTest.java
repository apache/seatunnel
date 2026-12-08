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

import org.apache.seatunnel.architecture.rules.PluginFactoryRules;

import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.condition.EnabledIfSystemProperty;

import java.nio.file.Path;
import java.nio.file.Paths;

import static org.junit.jupiter.api.Assertions.assertTrue;

/** Loads registered factories on the Maven test classpath of their owning module. */
@EnabledIfSystemProperty(named = "architecture.moduleFactoryChecks", matches = "true")
@Tag("architecture")
class PluginFactorySpecificationTest {
    /**
     * Validates registered Factory providers on their owning module's test classpath.
     *
     * <p>API and Connector modules write inventories for the cross-module SPI check. The Transform
     * module verifies the options of its registered factories.
     *
     * @throws Exception if service registrations, providers or inventory files cannot be processed
     */
    @Test
    void registeredFactoriesFollowTheirSpecifications() throws Exception {
        Path repository = Paths.get(System.getProperty("architecture.repoRoot")).toRealPath();
        Path module = Paths.get("").toRealPath();
        Path services = module.resolve("target/classes/META-INF/services");

        PluginFactoryRules.checkNoLegacyTransforms(services);
        if (module.equals(repository.resolve("seatunnel-transforms-v2"))) {
            PluginFactoryRules.checkTransforms(services);
            return;
        }

        boolean connector = module.startsWith(repository.resolve("seatunnel-connectors-v2"));
        assertTrue(
                connector || module.equals(repository.resolve("seatunnel-api")),
                () -> "Unexpected Factory check module " + module);
        PluginFactoryRules.checkConnectors(
                repository,
                services,
                connector,
                System.getProperty("architecture.artifactId"),
                Paths.get(System.getProperty("architecture.spiReports")));
    }
}
