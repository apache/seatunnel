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

package org.apache.seatunnel.transform.split;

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
import java.util.List;
import java.util.Set;

@AutoService(Factory.class)
public class SplitTransformFactory implements TableTransformFactory {
    @Override
    public String factoryIdentifier() {
        return "Split";
    }

    @Override
    public OptionRule optionRule() {
        // The rule of a single table: the separator, the field to split and the produced fields.
        OptionRule tableRule =
                OptionRule.builder()
                        .required(SplitTransformConfig.KEY_SEPARATOR)
                        .required(SplitTransformConfig.KEY_SPLIT_FIELD)
                        .required(
                                SplitTransformConfig.KEY_OUTPUT_FIELDS,
                                Conditions.notEmpty(SplitTransformConfig.KEY_OUTPUT_FIELDS)
                                        .and(
                                                Conditions.extension(
                                                        SplitTransformConfig.KEY_OUTPUT_FIELDS,
                                                        new UniqueOutputFieldsValidator())))
                        .build();
        return OptionRule.builder()
                .optional(
                        SplitTransformConfig.KEY_SEPARATOR,
                        SplitTransformConfig.KEY_SPLIT_FIELD,
                        SplitTransformConfig.KEY_OUTPUT_FIELDS)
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
        return () ->
                new SplitMultiCatalogTransform(context.getCatalogTables(), context.getOptions());
    }

    /**
     * Rejects duplicate names within {@code output_fields}; reusing the source column name once is
     * still permitted.
     */
    static class UniqueOutputFieldsValidator implements ConditionExtension<List<String>> {
        @Override
        public String description() {
            return "'output_fields' must not contain duplicate field names";
        }

        @Override
        public boolean evaluate(ReadonlyConfig config, List<String> value)
                throws OptionValidationException {
            if (value == null) {
                return true;
            }
            Set<String> seen = new HashSet<>();
            for (String field : value) {
                if (!seen.add(field)) {
                    throw new OptionValidationException(
                            String.format(
                                    "'output_fields' must not contain duplicate field name '%s'",
                                    field));
                }
            }
            return true;
        }
    }
}
