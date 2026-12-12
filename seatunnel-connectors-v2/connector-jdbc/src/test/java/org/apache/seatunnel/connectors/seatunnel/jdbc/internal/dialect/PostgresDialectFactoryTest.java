/*
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements.  See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership.  The ASF licenses this file
 * to you under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance
 * with the License.  You may obtain a copy of the License at
 *
 * http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package org.apache.seatunnel.connectors.seatunnel.jdbc.internal.dialect;

import org.apache.seatunnel.api.configuration.ReadonlyConfig;
import org.apache.seatunnel.api.table.catalog.Column;
import org.apache.seatunnel.api.table.converter.BasicTypeDefine;
import org.apache.seatunnel.api.table.type.BasicType;
import org.apache.seatunnel.api.table.type.VectorType;
import org.apache.seatunnel.common.exception.SeaTunnelRuntimeException;
import org.apache.seatunnel.connectors.seatunnel.jdbc.config.JdbcConnectionConfig;
import org.apache.seatunnel.connectors.seatunnel.jdbc.internal.dialect.psql.PostgresDialectFactory;

import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.ObjectInputStream;
import java.io.ObjectOutputStream;
import java.sql.Types;
import java.util.HashMap;
import java.util.Map;
import java.util.Optional;

public class PostgresDialectFactoryTest {

    @Test
    public void testPostgresDialectCreate() {
        PostgresDialectFactory postgresDialectFactory = new PostgresDialectFactory();
        JdbcDialect postgresLow = postgresDialectFactory.create("postgresLow", "");
        String[] fields = {"id", "name", "age"};
        String[] uniqueKeyField = {"id"};
        Optional<String> upsertStatement =
                postgresLow.getUpsertStatement("test", "test_a", fields, uniqueKeyField);
        Assertions.assertFalse(upsertStatement.isPresent());
    }
    /**
     * Discovery follows the actual selected factory and retains the explicit choice after shipping
     * the dialect to workers. PostgreSQL low mode must keep its no-upsert contract in both modes.
     */
    @Test
    public void testNativeMappingUsesMatchedFactoryAndSurvivesSerialization() throws Exception {
        for (String mode : new String[] {"", "postgresLow"}) {
            for (boolean nativeMapping : new boolean[] {false, true}) {
                Map<String, Object> options = new HashMap<>();
                options.put("url", "jdbc:postgresql://localhost:5432/test");
                options.put("driver", "org.postgresql.Driver");
                if (nativeMapping) {
                    options.put("postgres.vector_mapping", "native");
                }
                JdbcConnectionConfig config =
                        JdbcConnectionConfig.of(ReadonlyConfig.fromMap(options));
                JdbcDialect dialect =
                        JdbcDialectLoader.load(config.getUrl(), "Postgres", mode, config);
                ByteArrayOutputStream bytes = new ByteArrayOutputStream();
                try (ObjectOutputStream output = new ObjectOutputStream(bytes)) {
                    output.writeObject(dialect);
                }
                try (ObjectInputStream input =
                        new ObjectInputStream(new ByteArrayInputStream(bytes.toByteArray()))) {
                    JdbcDialect restored = (JdbcDialect) input.readObject();
                    Column column = restored.getJdbcDialectTypeMapper().mappingColumn(vectorType());
                    Assertions.assertEquals(
                            nativeMapping ? VectorType.VECTOR_FLOAT_TYPE : BasicType.STRING_TYPE,
                            column.getDataType());
                    if (nativeMapping) {
                        Assertions.assertEquals(Integer.valueOf(3), column.getScale());
                        Assertions.assertEquals(
                                "vector(3)",
                                restored.getTypeConverter().reconvert(column).getColumnType());
                    } else {
                        Assertions.assertEquals("text", column.getSourceType());
                        Assertions.assertThrows(
                                SeaTunnelRuntimeException.class,
                                () ->
                                        restored.getJdbcDialectTypeMapper()
                                                .mappingColumn(
                                                        BasicTypeDefine.builder()
                                                                .name("embedding")
                                                                .dataType("vector")
                                                                .columnType("vector(3)")
                                                                .build()));
                    }
                    if ("postgresLow".equals(mode)) {
                        Assertions.assertFalse(
                                restored.getUpsertStatement(
                                                "test",
                                                "items",
                                                new String[] {"id"},
                                                new String[] {"id"})
                                        .isPresent());
                    }
                }
            }
        }
    }

    /**
     * Inherited factory implementations can return a raw PostgreSQL dialect for these vendors.
     * Neither that implementation class nor its reported dialect name may enable native vectors.
     */
    @Test
    public void testCompatibleFactoriesDoNotInheritNativeMapping() {
        for (String factory : new String[] {"Highgo", "OpenGauss"}) {
            JdbcConnectionConfig legacy = JdbcConnectionConfig.builder().build();
            JdbcDialect dialect =
                    JdbcDialectLoader.load(
                            "jdbc:postgresql://localhost:5432/test", factory, "", legacy);
            Assertions.assertEquals(
                    BasicType.STRING_TYPE,
                    dialect.getJdbcDialectTypeMapper().mappingColumn(vectorType()).getDataType());
            JdbcConnectionConfig nativeConfig =
                    JdbcConnectionConfig.builder().postgresNativeVectorMapping(true).build();
            IllegalArgumentException error =
                    Assertions.assertThrows(
                            IllegalArgumentException.class,
                            () ->
                                    JdbcDialectLoader.load(
                                            "jdbc:postgresql://localhost:5432/test",
                                            factory,
                                            "",
                                            nativeConfig));
            Assertions.assertTrue(error.getMessage().contains(factory));
            Assertions.assertTrue(error.getMessage().contains("postgres.vector_mapping=native"));
        }
    }

    private static BasicTypeDefine vectorType() {
        return BasicTypeDefine.builder()
                .name("embedding")
                .dataType("vector")
                .columnType("vector(3)")
                .sqlType(Types.OTHER)
                .build();
    }
}
