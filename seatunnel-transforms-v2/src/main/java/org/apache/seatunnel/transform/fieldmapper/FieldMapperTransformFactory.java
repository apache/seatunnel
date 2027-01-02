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

package org.apache.seatunnel.transform.fieldmapper;

import org.apache.seatunnel.api.configuration.ReadonlyConfig;
import org.apache.seatunnel.api.configuration.util.ConditionExtension;
import org.apache.seatunnel.api.configuration.util.Conditions;
import org.apache.seatunnel.api.configuration.util.OptionRule;
import org.apache.seatunnel.api.configuration.util.OptionValidationException;
import org.apache.seatunnel.api.table.connector.TableTransform;
import org.apache.seatunnel.api.table.factory.Factory;
import org.apache.seatunnel.api.table.factory.TableTransformFactory;
import org.apache.seatunnel.api.table.factory.TableTransformFactoryContext;
import org.apache.seatunnel.transform.common.TableTransformRuleValidator;
import org.apache.seatunnel.transform.common.TransformCommonOptions;

import com.google.auto.service.AutoService;

import java.util.HashSet;
import java.util.Map;
import java.util.Set;

@AutoService(Factory.class)
public class FieldMapperTransformFactory implements TableTransformFactory {
    @Override
    public String factoryIdentifier() {
        return "FieldMapper";
    }

    @Override
    public OptionRule optionRule() {
        // The rule of a single table: the field mapping to apply.
        OptionRule tableRule =
                OptionRule.builder()
                        .required(
                                FieldMapperTransformConfig.FIELD_MAPPER,
                                Conditions.mapNotEmpty(FieldMapperTransformConfig.FIELD_MAPPER),
                                Conditions.extension(
                                        FieldMapperTransformConfig.FIELD_MAPPER,
                                        new UniqueOutputNamesValidator()))
                        .build();
        return OptionRule.builder()
                .optional(FieldMapperTransformConfig.FIELD_MAPPER)
                .optional(
                        TransformCommonOptions.MULTI_TABLES,
                        Conditions.extension(
                                TransformCommonOptions.MULTI_TABLES,
                                new TableTransformRuleValidator(tableRule)))
                .optional(TransformCommonOptions.TABLE_MATCH_REGEX)
                .optional(TransformCommonOptions.RULE_MATCH_MODE)
                .conditionalRule(
                        TransformCommonOptions.MULTI_TABLES,
                        TransformCommonOptions.MULTI_TABLES.defaultValue(),
                        tableRule)
                .build();
    }

    @Override
    public TableTransform createTransform(TableTransformFactoryContext context) {
        ReadonlyConfig options = context.getOptions();
        return () -> new FieldMapperMultiCatalogTransform(context.getCatalogTables(), options);
    }

    private static final class UniqueOutputNamesValidator
            implements ConditionExtension<Map<String, String>> {
        @Override
        public String description() {
            return "must map each input field to a distinct output name";
        }

        @Override
        public boolean evaluate(ReadonlyConfig config, Map<String, String> mapping) {
            if (mapping == null) {
                return true;
            }
            Set<String> names = new HashSet<>();
            for (String name : mapping.values()) {
                if (!names.add(name)) {
                    throw new OptionValidationException(
                            "Duplicate output field '%s' in FieldMapper option 'field_mapper'",
                            name);
                }
            }
            return true;
        }
    }
}
