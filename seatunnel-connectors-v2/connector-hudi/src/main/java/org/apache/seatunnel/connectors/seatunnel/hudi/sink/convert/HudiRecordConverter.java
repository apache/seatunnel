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

package org.apache.seatunnel.connectors.seatunnel.hudi.sink.convert;

import org.apache.seatunnel.api.table.type.SeaTunnelRow;
import org.apache.seatunnel.api.table.type.SeaTunnelRowType;
import org.apache.seatunnel.connectors.seatunnel.hudi.config.HudiTableConfig;
import org.apache.seatunnel.connectors.seatunnel.hudi.sink.convert.RowDataToAvroConverters.RowDataToAvroConverter;

import org.apache.avro.Schema;
import org.apache.avro.generic.GenericData;
import org.apache.hudi.common.model.HoodieAvroPayload;
import org.apache.hudi.common.model.HoodieAvroRecord;
import org.apache.hudi.common.model.HoodieKey;
import org.apache.hudi.common.model.HoodieRecord;
import org.apache.hudi.common.model.WriteOperationType;
import org.apache.hudi.common.util.Option;
import org.apache.hudi.common.util.StringUtils;
import org.apache.hudi.exception.HoodieKeyException;

import java.io.Serializable;
import java.util.HashMap;
import java.util.Map;
import java.util.UUID;

import static org.apache.seatunnel.connectors.seatunnel.hudi.sink.convert.RowDataToAvroConverters.createConverter;

/**
 * Builds the Avro payload and HoodieKey consumed by the native Hudi Java writer. Configured keys
 * retain their field-derived identity; append operations can generate identities when keys are
 * omitted.
 */
public class HudiRecordConverter implements Serializable {

    private static final String DEFAULT_PARTITION_PATH = "default";

    private static final String DEFAULT_PARTITION_PATH_SEPARATOR = "/";

    private static final String NULL_RECORD_KEY_PLACEHOLDER = "__null__";

    private static final String EMPTY_RECORD_KEY_PLACEHOLDER = "__empty__";

    private static final String[] NO_FIELDS = new String[0];

    // The Avro row conversion and the record key layout below depend only on the Avro schema, the
    // SeaTunnel row type and the table config, all of which are stable for a writer. They are
    // resolved once here instead of once per written row, which is the sink hot path.
    private transient RowPlan rowPlan;
    private transient Schema rowPlanSchema;
    // The cached plans below are lazily initialized and assume this converter is confined to one
    // writer thread (HudiRecordWriter is). Do not share an instance between concurrent writers; the
    // unsynchronized caches would race and could serve a plan built for another schema or config.
    private transient SeaTunnelRowType rowPlanRowType;
    private transient KeyPlan keyPlan;
    private transient HudiTableConfig keyPlanConfig;
    private transient Map<String, Integer> fieldIndexes;
    private transient SeaTunnelRowType fieldIndexesRowType;

    public HoodieRecord<HoodieAvroPayload> convertRow(
            Schema schema,
            SeaTunnelRowType seaTunnelRowType,
            SeaTunnelRow element,
            HudiTableConfig hudiTableConfig) {
        RowPlan plan = getOrCreateRowPlan(schema, seaTunnelRowType);
        GenericData.Record rec = new GenericData.Record(schema);
        for (int i = 0; i < plan.fieldPositions.length; i++) {
            rec.put(
                    plan.fieldPositions[i],
                    plan.converters[i].convert(plan.fieldSchemas[i], element.getField(i)));
        }
        return new HoodieAvroRecord<>(
                getHoodieKey(element, seaTunnelRowType, hudiTableConfig),
                new HoodieAvroPayload(Option.of(rec)));
    }

    /**
     * Generates a fresh append key only when key fields are omitted for INSERT or BULK_INSERT.
     * Explicit keys keep their existing validation and partition extraction. Generated identities
     * are not stable across replay, so retrying an append can create another record.
     */
    public HoodieKey getHoodieKey(
            SeaTunnelRow element,
            SeaTunnelRowType seaTunnelRowType,
            HudiTableConfig hudiTableConfig) {
        String partitionPath =
                hudiTableConfig.getPartitionFields() == null
                        ? ""
                        : getRecordPartitionPath(element, seaTunnelRowType, hudiTableConfig);
        String rowKey =
                hudiTableConfig.getRecordKeyFields() == null
                                && (hudiTableConfig.getOpType().equals(WriteOperationType.INSERT)
                                        || hudiTableConfig
                                                .getOpType()
                                                .equals(WriteOperationType.BULK_INSERT))
                        ? UUID.randomUUID().toString()
                        : getRecordKey(element, seaTunnelRowType, hudiTableConfig);
        return new HoodieKey(rowKey, partitionPath);
    }

    /**
     * Builds the record key layout once per table config. The comparison is by identity because the
     * writer keeps one config instance for its lifetime; a caller that mutates or replaces the
     * config has to pass the new instance in, which rebuilds the plan.
     */
    public String getRecordKey(
            SeaTunnelRow element,
            SeaTunnelRowType seaTunnelRowType,
            HudiTableConfig hudiTableConfig) {
        KeyPlan plan = getOrCreateKeyPlan(hudiTableConfig);
        Map<String, Integer> indexes = getOrCreateFieldIndexes(seaTunnelRowType);
        boolean keyIsNullEmpty = true;
        StringBuilder recordKey = new StringBuilder();
        for (int i = 0; i < plan.recordKeyFields.length; i++) {
            String recordKeyField = plan.recordKeyFieldsLowerCase[i];
            String recordKeyValue = fieldValueAsString(element, plan.recordKeyFields[i], indexes);
            if (recordKeyValue == null) {
                recordKey
                        .append(recordKeyField)
                        .append(":")
                        .append(NULL_RECORD_KEY_PLACEHOLDER)
                        .append(",");
            } else if (recordKeyValue.isEmpty()) {
                recordKey
                        .append(recordKeyField)
                        .append(":")
                        .append(EMPTY_RECORD_KEY_PLACEHOLDER)
                        .append(",");
            } else {
                recordKey.append(recordKeyField).append(":").append(recordKeyValue).append(",");
                keyIsNullEmpty = false;
            }
        }
        if (plan.recordKeyFields.length == 0) {
            // Reached for any op_type other than INSERT when record_key_fields is absent; a
            // meaningful failure beats the previous null pointer or StringIndexOutOfBounds.
            throw new HoodieKeyException(
                    "record_key_fields is required to build a record key for op_type "
                            + hudiTableConfig.getOpType());
        }
        recordKey.deleteCharAt(recordKey.length() - 1);
        if (keyIsNullEmpty) {
            throw new HoodieKeyException(
                    "recordKey values: \""
                            + recordKey
                            + "\" for fields: "
                            + hudiTableConfig.getRecordKeyFields()
                            + " cannot be entirely null or empty.");
        }
        return recordKey.toString();
    }

    public String getRecordPartitionPath(
            SeaTunnelRow element,
            SeaTunnelRowType seaTunnelRowType,
            HudiTableConfig hudiTableConfig) {
        if (hudiTableConfig.getPartitionFields().isEmpty()) {
            return "";
        }

        KeyPlan plan = getOrCreateKeyPlan(hudiTableConfig);
        Map<String, Integer> indexes = getOrCreateFieldIndexes(seaTunnelRowType);
        StringBuilder partitionPath = new StringBuilder();
        for (String partitionPathField : plan.partitionFields) {
            String fieldVal = fieldValueAsString(element, partitionPathField, indexes);
            if (fieldVal == null || fieldVal.isEmpty()) {
                partitionPath.append(partitionPathField).append("=").append(DEFAULT_PARTITION_PATH);
            } else {
                partitionPath.append(partitionPathField).append("=").append(fieldVal);
            }
            partitionPath.append(DEFAULT_PARTITION_PATH_SEPARATOR);
        }
        partitionPath.deleteCharAt(partitionPath.length() - 1);
        return partitionPath.toString();
    }

    public String getNestedFieldValAsString(
            SeaTunnelRow element, SeaTunnelRowType seaTunnelRowType, String fieldName) {
        return fieldValueAsString(element, fieldName, getOrCreateFieldIndexes(seaTunnelRowType));
    }

    /**
     * Reads one row field by name. The name to position mapping is resolved once per row type, so
     * the per-record path only does one lookup per field instead of rebuilding and scanning the
     * field name list.
     */
    private String fieldValueAsString(
            SeaTunnelRow element, String fieldName, Map<String, Integer> indexes) {
        Integer index = indexes.get(fieldName);
        return StringUtils.objToString(index == null ? null : element.getField(index));
    }

    private RowPlan getOrCreateRowPlan(Schema schema, SeaTunnelRowType seaTunnelRowType) {
        RowPlan plan = rowPlan;
        if (plan != null && schema == rowPlanSchema && seaTunnelRowType == rowPlanRowType) {
            return plan;
        }
        String[] fieldNames = seaTunnelRowType.getFieldNames();
        int[] fieldPositions = new int[fieldNames.length];
        RowDataToAvroConverter[] converters = new RowDataToAvroConverter[fieldNames.length];
        Schema[] fieldSchemas = new Schema[fieldNames.length];
        for (int i = 0; i < fieldNames.length; i++) {
            Schema.Field field = schema.getField(fieldNames[i]);
            if (field == null) {
                throw new IllegalArgumentException(
                        "The Avro schema of the Hudi table has no field named " + fieldNames[i]);
            }
            fieldPositions[i] = field.pos();
            converters[i] = createConverter(seaTunnelRowType.getFieldType(i));
            fieldSchemas[i] = field.schema();
        }
        plan = new RowPlan(fieldPositions, converters, fieldSchemas);
        this.rowPlan = plan;
        this.rowPlanSchema = schema;
        this.rowPlanRowType = seaTunnelRowType;
        return plan;
    }

    private KeyPlan getOrCreateKeyPlan(HudiTableConfig hudiTableConfig) {
        KeyPlan plan = keyPlan;
        if (plan != null && hudiTableConfig == keyPlanConfig) {
            return plan;
        }
        plan = new KeyPlan(hudiTableConfig);
        this.keyPlan = plan;
        this.keyPlanConfig = hudiTableConfig;
        return plan;
    }

    private Map<String, Integer> getOrCreateFieldIndexes(SeaTunnelRowType seaTunnelRowType) {
        Map<String, Integer> indexes = fieldIndexes;
        if (indexes != null && seaTunnelRowType == fieldIndexesRowType) {
            return indexes;
        }
        String[] fieldNames = seaTunnelRowType.getFieldNames();
        indexes = new HashMap<>(Math.max(4, fieldNames.length * 2));
        for (int i = 0; i < fieldNames.length; i++) {
            // A duplicated field name resolves to its first position, as indexOf did before.
            indexes.putIfAbsent(fieldNames[i], i);
        }
        this.fieldIndexes = indexes;
        this.fieldIndexesRowType = seaTunnelRowType;
        return indexes;
    }

    /** Row conversion plan: one converter and one Avro field schema per written field. */
    private static final class RowPlan {
        private final int[] fieldPositions;
        private final RowDataToAvroConverter[] converters;
        private final Schema[] fieldSchemas;

        private RowPlan(
                int[] fieldPositions, RowDataToAvroConverter[] converters, Schema[] fieldSchemas) {
            this.fieldPositions = fieldPositions;
            this.converters = converters;
            this.fieldSchemas = fieldSchemas;
        }
    }

    /** Record key and partition layout parsed once from the table config. */
    private static final class KeyPlan {
        private final String[] recordKeyFields;
        private final String[] recordKeyFieldsLowerCase;
        private final String[] partitionFields;

        private KeyPlan(HudiTableConfig hudiTableConfig) {
            // record_key_fields is optional for an INSERT, and a partitioned INSERT without one
            // resolves its partition path through this plan before it generates a key. Parse the
            // two layouts independently so the absent key does not fail the partition lookup.
            this.recordKeyFields = splitFieldNames(hudiTableConfig.getRecordKeyFields());
            this.recordKeyFieldsLowerCase = new String[recordKeyFields.length];
            for (int i = 0; i < recordKeyFields.length; i++) {
                this.recordKeyFieldsLowerCase[i] = recordKeyFields[i].toLowerCase();
            }
            this.partitionFields = splitFieldNames(hudiTableConfig.getPartitionFields());
        }

        private static String[] splitFieldNames(String fieldNames) {
            return fieldNames == null ? NO_FIELDS : fieldNames.split(",");
        }
    }
}
