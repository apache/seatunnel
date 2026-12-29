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

package org.apache.seatunnel.transform.regexextract;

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
public class RegexExtractTransformFactory implements TableTransformFactory {

    @Override
    public String factoryIdentifier() {
        return "RegexExtract";
    }

    @Override
    public OptionRule optionRule() {
        // The rule of a single table: the source field, the pattern and the produced fields,
        // optionally with default values for unmatched groups.
        OptionRule tableRule =
                OptionRule.builder()
                        .required(RegexExtractTransformConfig.KEY_SOURCE_FIELD)
                        .required(RegexExtractTransformConfig.KEY_REGEX_PATTERN)
                        .required(
                                RegexExtractTransformConfig.KEY_OUTPUT_FIELDS,
                                Conditions.notEmpty(RegexExtractTransformConfig.KEY_OUTPUT_FIELDS)
                                        .and(
                                                Conditions.extension(
                                                        RegexExtractTransformConfig
                                                                .KEY_OUTPUT_FIELDS,
                                                        new UniqueOutputFieldsValidator())))
                        .optional(
                                RegexExtractTransformConfig.KEY_DEFAULT_VALUES,
                                Conditions.extension(
                                        RegexExtractTransformConfig.KEY_DEFAULT_VALUES,
                                        new DefaultValuesLengthValidator()))
                        .build();
        return OptionRule.builder()
                .optional(
                        RegexExtractTransformConfig.KEY_SOURCE_FIELD,
                        RegexExtractTransformConfig.KEY_REGEX_PATTERN,
                        RegexExtractTransformConfig.KEY_OUTPUT_FIELDS,
                        RegexExtractTransformConfig.KEY_DEFAULT_VALUES)
                .optional(
                        TransformCommonOptions.MULTI_TABLES,
                        Conditions.extension(
                                TransformCommonOptions.MULTI_TABLES,
                                new TableTransformRuleValidator(tableRule)))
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
                new RegexExtractMultiCatalogTransform(
                        context.getCatalogTables(), context.getOptions());
    }

    static class DefaultValuesLengthValidator implements ConditionExtension<List<String>> {
        @Override
        public String description() {
            return "'default_values' length must equal 'output_fields' length";
        }

        @Override
        public boolean evaluate(ReadonlyConfig config, List<String> value) {
            if (value == null) {
                return true;
            }
            List<String> outputFields = config.get(RegexExtractTransformConfig.KEY_OUTPUT_FIELDS);
            return outputFields == null || value.size() == outputFields.size();
        }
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
