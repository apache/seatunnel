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

package org.apache.seatunnel.connectors.seatunnel.nebulagraph.config;

import org.apache.seatunnel.api.configuration.ReadonlyConfig;
import org.apache.seatunnel.api.configuration.util.ConfigValidator;
import org.apache.seatunnel.connectors.seatunnel.nebulagraph.exception.NebulaGraphConnectorException;
import org.apache.seatunnel.connectors.seatunnel.nebulagraph.sink.NebulaGraphSinkFactory;

import org.junit.jupiter.api.Test;

import com.vesoft.nebula.client.graph.data.HostAddress;

import java.util.Arrays;
import java.util.HashMap;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

class NebulaGraphSinkConfigTest {

    @Test
    void parsesHostNamesAndBracketedIpv6Addresses() {
        HostAddress hostname = NebulaGraphSinkConfig.parseHost("graphd:9669");
        HostAddress ipv6 = NebulaGraphSinkConfig.parseHost("[2001:db8::1]:9669");

        assertEquals("graphd", hostname.getHost());
        assertEquals(9669, hostname.getPort());
        assertEquals("2001:db8::1", ipv6.getHost());
        assertEquals(9669, ipv6.getPort());
    }

    @Test
    void rejectsMalformedAddresses() {
        assertThrows(
                NebulaGraphConnectorException.class,
                () -> NebulaGraphSinkConfig.parseHost("2001:db8::1:9669"));
        assertThrows(
                NebulaGraphConnectorException.class,
                () -> NebulaGraphSinkConfig.parseHost("graphd:70000"));
        assertThrows(
                NebulaGraphConnectorException.class,
                () -> NebulaGraphSinkConfig.parseHost("graphd"));
    }

    @Test
    void validatesNumericOptionsAndIdentifiers() {
        Map<String, Object> invalidBatchSize = validValues();
        invalidBatchSize.put("batch_size", 0);
        assertThrows(
                NebulaGraphConnectorException.class,
                () -> NebulaGraphSinkConfig.of(ReadonlyConfig.fromMap(invalidBatchSize)));

        Map<String, Object> invalidTag = validValues();
        invalidTag.put("tag", "person; DROP SPACE test");
        NebulaGraphConnectorException exception =
                assertThrows(
                        NebulaGraphConnectorException.class,
                        () -> NebulaGraphSinkConfig.of(ReadonlyConfig.fromMap(invalidTag)));
        assertTrue(exception.getMessage().contains("tag"));

        Map<String, Object> invalidSpace = validValues();
        invalidSpace.put("space", "test` MATCH (v) RETURN v");
        assertThrows(
                NebulaGraphConnectorException.class,
                () -> NebulaGraphSinkConfig.of(ReadonlyConfig.fromMap(invalidSpace)));
    }

    @Test
    void rejectsDuplicateWriteFields() {
        Map<String, Object> values = validValues();
        values.put("write_fields", Arrays.asList("name", "name"));

        NebulaGraphConnectorException exception =
                assertThrows(
                        NebulaGraphConnectorException.class,
                        () -> NebulaGraphSinkConfig.of(ReadonlyConfig.fromMap(values)));
        assertTrue(exception.getMessage().contains("duplicate"));
    }

    @Test
    void acceptsVertexAndEdgeTargetsThroughFactoryRules() {
        NebulaGraphSinkFactory factory = new NebulaGraphSinkFactory();
        ReadonlyConfig vertexConfig = ReadonlyConfig.fromMap(validValues());
        ConfigValidator.of(vertexConfig).validate(factory.optionRule());
        assertFalse(NebulaGraphSinkConfig.of(vertexConfig).writesEdges());

        ReadonlyConfig edgeConfig = ReadonlyConfig.fromMap(edgeValues());
        ConfigValidator.of(edgeConfig).validate(factory.optionRule());
        NebulaGraphSinkConfig config = NebulaGraphSinkConfig.of(edgeConfig);
        assertTrue(config.writesEdges());
        assertEquals("follows", config.getEdgeType());
        assertNull(config.getRankField());
        assertEquals(NebulaGraphWriteMode.INSERT, config.getWriteMode());
    }

    @Test
    void rejectsInvalidEdgeOptions() {
        assertInvalidEdgeOption("tag", "person", "cannot be used with 'edge_type'");
        assertInvalidEdgeOption("vid_field", "id", "vid_field");
        assertInvalidEdgeOption("dst_vid_field", "", "dst_vid_field");
        assertInvalidEdgeOption("rank_field", "", "rank_field");
        assertInvalidEdgeOption("edge_type", "follows; DROP SPACE test", "edge_type");
        assertInvalidEdgeOption("write_mode", "UPDATE", "INSERT");

        Map<String, Object> vertex = validValues();
        vertex.put("rank_field", "rank");
        assertThrows(
                NebulaGraphConnectorException.class,
                () -> NebulaGraphSinkConfig.of(ReadonlyConfig.fromMap(vertex)));
    }

    private static void assertInvalidEdgeOption(String option, String value, String message) {
        Map<String, Object> values = edgeValues();
        values.put(option, value);
        NebulaGraphConnectorException exception =
                assertThrows(
                        NebulaGraphConnectorException.class,
                        () -> NebulaGraphSinkConfig.of(ReadonlyConfig.fromMap(values)));
        assertTrue(exception.getMessage().contains(message), exception.getMessage());
    }

    private static Map<String, Object> edgeValues() {
        Map<String, Object> values = validValues();
        values.remove("tag");
        values.remove("vid_field");
        values.put("edge_type", "follows");
        values.put("src_vid_field", "source_id");
        values.put("dst_vid_field", "destination_id");
        return values;
    }

    static NebulaGraphSinkConfig validConfig(Map<String, Object> overrides) {
        Map<String, Object> values = validValues();
        values.putAll(overrides);
        return NebulaGraphSinkConfig.of(ReadonlyConfig.fromMap(values));
    }

    private static Map<String, Object> validValues() {
        Map<String, Object> values = new HashMap<>();
        values.put("hosts", Arrays.asList("graphd:9669"));
        values.put("username", "root");
        values.put("password", "nebula");
        values.put("space", "test");
        values.put("tag", "person");
        values.put("vid_field", "id");
        return values;
    }
}
