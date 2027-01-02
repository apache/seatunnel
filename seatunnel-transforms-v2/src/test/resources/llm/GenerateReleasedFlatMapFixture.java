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
import org.apache.seatunnel.api.table.type.BasicType;
import org.apache.seatunnel.api.table.type.SeaTunnelRow;
import org.apache.seatunnel.api.transform.SeaTunnelTransform;
import org.apache.seatunnel.common.utils.SerializationUtils;
import org.apache.seatunnel.transform.calcite.CalciteMultiCatalogTransform;
import org.apache.seatunnel.transform.nlpmodel.llm.LLMMultiCatalogTransform;

import java.io.ObjectStreamClass;
import java.nio.file.Files;
import java.nio.file.Paths;
import java.util.Arrays;
import java.util.Base64;
import java.util.Collections;
import java.util.List;

public class GenerateReleasedFlatMapFixture {
    public static void main(String[] args) throws Exception {
        assertReleasedUid(AbstractMultiCatalogFlatMapTransform.class, -7262605268768191912L);
        assertReleasedUid(ChainedFlatMapTransform.class, 7962713155715660793L);
        if (AbstractMultiCatalogFlatMapTransform.class
                .isAssignableFrom(LLMMultiCatalogTransform.class)) {
            throw new IllegalStateException("Load the original 3.1.0 wrappers first");
        }
        List<CatalogTable> input = Arrays.asList(table("one"), table("two"));
        ReadonlyConfig options =
                ReadonlyConfig.fromMap(Collections.singletonMap("table_match_regex", "unmatched"));
        SeaTunnelTransform<SeaTunnelRow> chain =
                new ChainedFlatMapTransform(
                        Collections.singletonList(new CalciteMultiCatalogTransform(input, options)));
        SeaTunnelTransform<SeaTunnelRow> llm = new LLMMultiCatalogTransform(input, options);
        byte[] bytes = SerializationUtils.serialize(new Object[] {chain, llm});
        Files.write(Paths.get(args[0]), Base64.getMimeEncoder(76, new byte[] {'\n'}).encode(bytes));
    }

    private static void assertReleasedUid(Class<?> type, long uid) {
        if (ObjectStreamClass.lookup(type).getSerialVersionUID() != uid) {
            throw new IllegalStateException("Unexpected descriptor: " + type.getName());
        }
    }

    private static CatalogTable table(String name) {
        return CatalogTable.of(
                TableIdentifier.of("catalog", TablePath.of("test", name)),
                TableSchema.builder()
                        .column(
                                PhysicalColumn.of(
                                        "text",
                                        BasicType.STRING_TYPE,
                                        (Long) null,
                                        true,
                                        null,
                                        null))
                        .build(),
                Collections.emptyMap(),
                Collections.emptyList(),
                "fixture table");
    }
}
