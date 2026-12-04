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

package org.apache.seatunnel.engine.common.config;

import org.apache.seatunnel.api.metadata.MetadataConfig;

import org.junit.jupiter.api.Test;

import java.io.ByteArrayInputStream;
import java.io.FileInputStream;
import java.nio.charset.StandardCharsets;
import java.nio.file.Paths;
import java.util.Collections;
import java.util.Properties;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Unit tests for {@link YamlSeaTunnelDomConfigProcessor} focusing on Metadata and worker group
 * config parsing.
 */
public class YamlSeaTunnelDomConfigProcessorTest {

    @Test
    public void testParseMetadataConfigWithNestedProvider() throws Exception {
        String configPath =
                Paths.get(
                                YamlSeaTunnelDomConfigProcessorTest.class
                                        .getResource("/conf/datasource-nested-config.yaml")
                                        .toURI())
                        .toString();

        SeaTunnelConfig config =
                new YamlSeaTunnelConfigBuilder(new FileInputStream(configPath)).build();
        MetadataConfig metadataConfig = config.getEngineConfig().getMetadataConfig();

        // Verify basic settings
        assertTrue(metadataConfig.isEnabled());
        assertEquals("test_kind", metadataConfig.getKind());

        // Verify nested provider properties are parsed correctly
        assertEquals(3, metadataConfig.getProperties().size());
        assertEquals("http://127.0.0.1:8090", metadataConfig.getProperties().get("test_config1"));
        assertEquals("test_metalake", metadataConfig.getProperties().get("test_config2"));
        assertEquals("test", metadataConfig.getProperties().get("test_config3"));
    }

    @Test
    public void testWorkerGroupIsDisabledByDefault() {
        SeaTunnelConfig config = buildConfig("seatunnel:\n  engine:\n    backup-count: 1\n");

        assertFalse(config.getEngineConfig().getWorkerGroupConfig().isEnabled());
        assertNull(config.getEngineConfig().getWorkerName());
    }

    @Test
    public void testParseWorkerGroupSwitchAndWorkerName() {
        SeaTunnelConfig config =
                buildConfig(
                        "seatunnel:\n"
                                + "  engine:\n"
                                + "    worker-name: worker-a\n"
                                + "    worker-group:\n"
                                + "      enabled: true\n");

        assertEquals("worker-a", config.getEngineConfig().getWorkerName());
        assertTrue(config.getEngineConfig().getWorkerGroupConfig().isEnabled());
    }

    @Test
    public void testGroupDefinitionsAreNotReadFromTheFile() {
        // Groups are managed through the REST API. A definition left in the file is reported as an
        // unrecognized element and must not stop the node from starting.
        SeaTunnelConfig config =
                buildConfig(
                        "seatunnel:\n"
                                + "  engine:\n"
                                + "    worker-group:\n"
                                + "      enabled: true\n"
                                + "      groups:\n"
                                + "        A: [\"worker-a\"]\n"
                                + "      exclude-from-default: [\"worker-a\"]\n");

        assertTrue(config.getEngineConfig().getWorkerGroupConfig().isEnabled());
    }

    @Test
    public void testWorkerNameCanComeFromSystemProperty() {
        Properties properties = new Properties();
        properties.setProperty("test.worker.name", "worker-from-property");
        SeaTunnelConfig config =
                new YamlSeaTunnelConfigBuilder(
                                toStream(
                                        "seatunnel:\n"
                                                + "  engine:\n"
                                                + "    worker-name: ${test.worker.name}\n"))
                        .setProperties(properties)
                        .build();

        assertEquals("worker-from-property", config.getEngineConfig().getWorkerName());
    }

    @Test
    public void testInvalidWorkerNameIsRejectedAtStartup() {
        assertInvalid(
                "    worker-name: \"host:5801\"\n", "Invalid 'worker-name' value 'host:5801'");
        assertInvalid(
                "    worker-name: \"" + String.join("", Collections.nCopies(64, "w")) + "\"\n",
                "Invalid 'worker-name' value");
    }

    private static void assertInvalid(String engineSection, String expectedMessage) {
        Throwable error =
                assertThrows(
                        Throwable.class,
                        () -> buildConfig("seatunnel:\n  engine:\n" + engineSection));
        StringBuilder messages = new StringBuilder();
        for (Throwable current = error; current != null; current = current.getCause()) {
            messages.append(current.getMessage()).append('\n');
        }
        assertTrue(
                messages.toString().contains(expectedMessage),
                "Expected '" + expectedMessage + "' in: " + messages);
    }

    private static SeaTunnelConfig buildConfig(String yaml) {
        return new YamlSeaTunnelConfigBuilder(toStream(yaml)).build();
    }

    private static ByteArrayInputStream toStream(String yaml) {
        return new ByteArrayInputStream(yaml.getBytes(StandardCharsets.UTF_8));
    }
}
