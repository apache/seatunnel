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

package org.apache.seatunnel.connectors.seatunnel.jdbc.config;

import org.apache.seatunnel.api.configuration.ReadonlyConfig;
import org.apache.seatunnel.connectors.seatunnel.jdbc.source.StringSplitStrategy;

import org.junit.jupiter.api.Test;

import java.util.Arrays;
import java.util.HashMap;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

public class JdbcSourceConfigTest {

    @Test
    public void nativeJsonRequiresExplicitOptIn() {
        Map<String, Object> options = baseConfig();
        options.put("url", "jdbc:snowflake://example.snowflakecomputing.com");
        options.put("driver", "net.snowflake.client.jdbc.SnowflakeDriver");
        assertFalse(JdbcSourceConfig.of(ReadonlyConfig.fromMap(options)).isNativeJsonEnabled());
        options.put("handle_json_as_string", false);
        assertTrue(JdbcSourceConfig.of(ReadonlyConfig.fromMap(options)).isNativeJsonEnabled());
    }

    @Test
    public void testStringSplitStrategyIsUnsetByDefault() {
        JdbcSourceConfig sourceConfig = JdbcSourceConfig.of(ReadonlyConfig.fromMap(baseConfig()));

        assertNull(sourceConfig.getStringSplitStrategy());
    }

    @Test
    public void testResolveExplicitStringSplitStrategy() {
        Map<String, Object> configMap = baseConfig();
        configMap.put("split.string-strategy", "range");

        JdbcSourceConfig sourceConfig = JdbcSourceConfig.of(ReadonlyConfig.fromMap(configMap));

        assertEquals(StringSplitStrategy.RANGE, sourceConfig.getStringSplitStrategy());
    }

    @Test
    public void testDuplicateTablePathInTableListRejected() {
        Map<String, Object> configMap = baseConfig();
        configMap.put(
                "table_list", Arrays.asList(tableEntry("public.test"), tableEntry("public.test")));

        IllegalArgumentException exception =
                assertThrows(
                        IllegalArgumentException.class,
                        () -> JdbcSourceConfig.of(ReadonlyConfig.fromMap(configMap)));

        assertTrue(exception.getMessage().contains("duplicate"));
    }

    private Map<String, Object> tableEntry(String tablePath) {
        Map<String, Object> tableEntry = new HashMap<>();
        tableEntry.put("table_path", tablePath);
        return tableEntry;
    }

    private Map<String, Object> baseConfig() {
        Map<String, Object> configMap = new HashMap<>();
        configMap.put("url", "jdbc:postgresql://localhost:5432/test");
        configMap.put("driver", "org.postgresql.Driver");
        configMap.put("table_path", "public.test");
        return configMap;
    }
}
