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
import org.apache.seatunnel.api.configuration.util.ConfigValidator;
import org.apache.seatunnel.api.table.catalog.CatalogTable;
import org.apache.seatunnel.api.table.catalog.CatalogTableUtil;
import org.apache.seatunnel.api.table.type.BasicType;
import org.apache.seatunnel.api.table.type.SeaTunnelDataType;
import org.apache.seatunnel.api.table.type.SeaTunnelRow;
import org.apache.seatunnel.api.table.type.SeaTunnelRowType;
import org.apache.seatunnel.transform.regexextract.RegexExtractTransform;
import org.apache.seatunnel.transform.regexextract.RegexExtractTransformConfig;
import org.apache.seatunnel.transform.regexextract.RegexExtractTransformFactory;
import org.apache.seatunnel.transform.split.SplitTransform;
import org.apache.seatunnel.transform.split.SplitTransformConfig;
import org.apache.seatunnel.transform.split.SplitTransformFactory;

import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

import java.util.Arrays;
import java.util.HashMap;
import java.util.Map;

class MultipleFieldOutputTransformTest {
    @Test
    void preservesOutputOrder() {
        assertOutputs(
                "part",
                new String[] {"msg", "part", "code"},
                new Object[] {"ABC-123", "ABC", "123"});
    }

    @Test
    void reusesAnInputColumnOnce() {
        assertOutputs("msg", new String[] {"msg", "code"}, new Object[] {"ABC", "123"});
    }

    private void assertOutputs(String firstOutput, String[] names, Object[] values) {
        SeaTunnelRowType rowType =
                new SeaTunnelRowType(
                        new String[] {"msg"}, new SeaTunnelDataType[] {BasicType.STRING_TYPE});
        CatalogTable table =
                CatalogTableUtil.getCatalogTable("catalog", "db", "schema", "messages", rowType);
        Map<String, Object> split = new HashMap<>();
        split.put("output_fields", Arrays.asList(firstOutput, "code"));
        split.put("split_field", "msg");
        split.put("separator", "-");
        ReadonlyConfig splitOptions = ReadonlyConfig.fromMap(split);
        ConfigValidator.of(splitOptions).validate(new SplitTransformFactory().optionRule());

        Map<String, Object> regex = new HashMap<>();
        regex.put("output_fields", Arrays.asList(firstOutput, "code"));
        regex.put("source_field", "msg");
        regex.put("regex_pattern", "([A-Z]+)-([0-9]+)");
        ReadonlyConfig regexOptions = ReadonlyConfig.fromMap(regex);
        ConfigValidator.of(regexOptions).validate(new RegexExtractTransformFactory().optionRule());

        for (MultipleFieldOutputTransform transform :
                Arrays.asList(
                        new SplitTransform(SplitTransformConfig.of(splitOptions), table),
                        new RegexExtractTransform(
                                RegexExtractTransformConfig.of(regexOptions), table))) {
            Assertions.assertArrayEquals(
                    names,
                    transform
                            .getProducedCatalogTable()
                            .getTableSchema()
                            .toPhysicalRowDataType()
                            .getFieldNames());
            Assertions.assertArrayEquals(
                    values, transform.map(new SeaTunnelRow(new Object[] {"ABC-123"})).getFields());
        }
    }
}
