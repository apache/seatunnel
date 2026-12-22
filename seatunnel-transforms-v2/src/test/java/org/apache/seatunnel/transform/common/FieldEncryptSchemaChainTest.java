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

package org.apache.seatunnel.transform.common;

import org.apache.seatunnel.api.configuration.ReadonlyConfig;
import org.apache.seatunnel.api.table.catalog.CatalogTable;
import org.apache.seatunnel.api.table.catalog.PhysicalColumn;
import org.apache.seatunnel.api.table.catalog.TableIdentifier;
import org.apache.seatunnel.api.table.catalog.TablePath;
import org.apache.seatunnel.api.table.catalog.TableSchema;
import org.apache.seatunnel.api.table.schema.event.AlterTableAddColumnEvent;
import org.apache.seatunnel.api.table.schema.event.SchemaChangeEvent;
import org.apache.seatunnel.api.table.type.BasicType;
import org.apache.seatunnel.api.table.type.SeaTunnelRow;
import org.apache.seatunnel.transform.encrypt.FieldEncryptTransform;
import org.apache.seatunnel.transform.encrypt.FieldEncryptTransformConfig;
import org.apache.seatunnel.transform.filter.FilterFieldTransform;

import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.Base64;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

class FieldEncryptSchemaChainTest {

    private static final String KEY =
            "base64:"
                    + Base64.getEncoder()
                            .encodeToString(
                                    "0123456789abcdef"
                                            .getBytes(java.nio.charset.StandardCharsets.UTF_8));

    @Test
    void testFilterBeforeFieldEncryptAddColumnFirstKeepsSecretEncrypted() {
        CatalogTable source = table("id", "secret", "note");
        ChainedMapTransform chain = chainWithFilterBeforeEncrypt(source);

        SchemaChangeEvent event =
                AlterTableAddColumnEvent.addFirst(
                        source.getTableId(),
                        PhysicalColumn.of("x", BasicType.STRING_TYPE, 64L, true, null, null));
        Assertions.assertSame(event, chain.mapSchemaChangeEvent(event));

        // The source now emits a leading x column; Filter projects it away before FieldEncrypt.
        SeaTunnelRow output =
                chain.map(
                        new SeaTunnelRow(
                                new Object[] {"x-value", "1", "my-secret", "public-note"}));
        Assertions.assertEquals("1", output.getField(0));
        Assertions.assertNotEquals("my-secret", output.getField(1));
        Assertions.assertEquals("public-note", output.getField(2));
        Assertions.assertEquals(
                Arrays.asList("id", "secret", "note"), fieldNames(chain.getProducedCatalogTable()));
    }

    @Test
    void testFilterBeforeFieldEncryptRepeatedAddColumnFirstKeepsSecretEncrypted() {
        CatalogTable source = table("id", "secret", "note");
        ChainedMapTransform chain = chainWithFilterBeforeEncrypt(source);

        for (String column : Arrays.asList("x1", "x2")) {
            SchemaChangeEvent event =
                    AlterTableAddColumnEvent.addFirst(
                            source.getTableId(),
                            PhysicalColumn.of(
                                    column, BasicType.STRING_TYPE, 64L, true, null, null));
            Assertions.assertSame(event, chain.mapSchemaChangeEvent(event));
        }

        SeaTunnelRow output =
                chain.map(
                        new SeaTunnelRow(
                                new Object[] {"x2", "x1", "1", "my-secret", "public-note"}));
        Assertions.assertEquals("1", output.getField(0));
        Assertions.assertNotEquals("my-secret", output.getField(1));
        Assertions.assertEquals("public-note", output.getField(2));
    }

    private ChainedMapTransform chainWithFilterBeforeEncrypt(CatalogTable source) {
        FilterFieldTransform filter =
                new FilterFieldTransform(
                        ReadonlyConfig.fromMap(
                                Collections.singletonMap(
                                        "include_fields", Arrays.asList("id", "secret", "note"))),
                        source);
        FieldEncryptTransform encrypt =
                new FieldEncryptTransform(encryptConfig(), filter.getProducedCatalogTable());
        return new ChainedMapTransform(Arrays.asList(filter, encrypt));
    }

    private ReadonlyConfig encryptConfig() {
        Map<String, Object> config = new HashMap<>();
        config.put(FieldEncryptTransformConfig.FIELDS.key(), Collections.singletonList("secret"));
        config.put(FieldEncryptTransformConfig.KEY.key(), KEY);
        return ReadonlyConfig.fromMap(config);
    }

    private CatalogTable table(String... columns) {
        TableSchema.Builder schema = TableSchema.builder();
        for (String column : columns) {
            schema.column(PhysicalColumn.of(column, BasicType.STRING_TYPE, 64L, true, null, null));
        }
        return CatalogTable.of(
                TableIdentifier.of("catalog", TablePath.DEFAULT),
                schema.build(),
                new HashMap<>(),
                new ArrayList<>(),
                "comment");
    }

    private List<String> fieldNames(CatalogTable catalogTable) {
        return catalogTable.getTableSchema().getColumns().stream()
                .map(column -> column.getName())
                .collect(java.util.stream.Collectors.toList());
    }
}
