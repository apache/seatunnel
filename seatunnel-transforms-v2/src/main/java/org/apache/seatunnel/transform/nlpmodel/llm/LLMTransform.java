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

package org.apache.seatunnel.transform.nlpmodel.llm;

import org.apache.seatunnel.api.configuration.ReadonlyConfig;
import org.apache.seatunnel.api.table.catalog.CatalogTable;
import org.apache.seatunnel.api.table.catalog.Column;
import org.apache.seatunnel.api.table.catalog.PhysicalColumn;
import org.apache.seatunnel.api.table.catalog.SeaTunnelDataTypeConvertorUtil;
import org.apache.seatunnel.api.table.type.SeaTunnelDataType;
import org.apache.seatunnel.api.table.type.SeaTunnelRow;
import org.apache.seatunnel.api.table.type.SeaTunnelRowAccessor;
import org.apache.seatunnel.api.table.type.SqlType;
import org.apache.seatunnel.api.transform.SeaTunnelFlatMapTransform;
import org.apache.seatunnel.transform.common.SingleFieldOutputTransform;
import org.apache.seatunnel.transform.exception.TransformCommonError;
import org.apache.seatunnel.transform.nlpmodel.ModelInvocationErrorType;
import org.apache.seatunnel.transform.nlpmodel.ModelInvocationException;
import org.apache.seatunnel.transform.nlpmodel.ModelProvider;
import org.apache.seatunnel.transform.nlpmodel.ModelTransformConfig;
import org.apache.seatunnel.transform.nlpmodel.llm.remote.Model;
import org.apache.seatunnel.transform.nlpmodel.llm.remote.custom.CustomModel;
import org.apache.seatunnel.transform.nlpmodel.llm.remote.kimiai.KimiAIModel;
import org.apache.seatunnel.transform.nlpmodel.llm.remote.microsoft.MicrosoftModel;
import org.apache.seatunnel.transform.nlpmodel.llm.remote.openai.OpenAIModel;

import lombok.NonNull;
import lombok.SneakyThrows;
import lombok.extern.slf4j.Slf4j;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;

/**
 * Adds a column computed by a large language model.
 *
 * <p>The transform is a map transform for one row at a time and a flat-map transform when {@code
 * process_batch_size} is larger than one: rows are then held back until the batch is full and
 * released together, or on {@link #flush()}. Engines run the flat-map contract when a transform
 * offers both.
 */
@Slf4j
public class LLMTransform extends SingleFieldOutputTransform
        implements SeaTunnelFlatMapTransform<SeaTunnelRow> {
    // Implicit UID at 8bea8c681cacccbd99fa642ca0853718980b9234, before strictBooleanOutput.
    // Reproduce with serialver as documented in src/test/resources/llm/README.md.
    private static final long serialVersionUID = 4711686225005641485L;

    private final ReadonlyConfig config;
    private final SeaTunnelDataType<?> outputDataType;
    private final boolean strictBooleanOutput;
    // 0 on instances restored from a plan written before this field existed: one row per request.
    private final int processBatchSize;
    private Model model;

    // Owned by the task's serialized transform calls. Pending inputs are replayed from source
    // state after failure because engines flush them before checkpointing.
    private transient List<SeaTunnelRow> pendingRows;

    public LLMTransform(@NonNull ReadonlyConfig config, @NonNull CatalogTable inputCatalogTable) {
        super(inputCatalogTable);
        this.config = config;
        this.outputDataType =
                SeaTunnelDataTypeConvertorUtil.deserializeSeaTunnelDataType(
                        "output", config.get(LLMTransformConfig.OUTPUT_DATA_TYPE).toString());
        this.strictBooleanOutput = config.get(LLMTransformConfig.STRICT_BOOLEAN_OUTPUT);
        this.processBatchSize = config.get(LLMTransformConfig.PROCESS_BATCH_SIZE);
        if (processBatchSize < 1) {
            throw new IllegalArgumentException(
                    String.format(
                            "%s must be at least 1, but was %d",
                            LLMTransformConfig.PROCESS_BATCH_SIZE.key(), processBatchSize));
        }
        if (processBatchSize > 100) {
            log.warn(
                    "LLM process_batch_size={} buffers more than 100 rows per table; check the model context window and checkpoint timeout",
                    processBatchSize);
        }
    }

    /** Restored legacy instances have no stored batch size and still use one request per row. */
    private int batchSize() {
        return Math.max(processBatchSize, 1);
    }

    /**
     * Holds the row back until {@code process_batch_size} rows are pending, then sends them in one
     * request. With a batch size of 1 this is the per-row map contract.
     */
    @Override
    public List<SeaTunnelRow> flatMap(SeaTunnelRow row) {
        if (batchSize() == 1) {
            SeaTunnelRow output = map(row);
            return output == null ? Collections.emptyList() : Collections.singletonList(output);
        }
        if (pendingRows == null) {
            // Not pre-sized to the batch size: the option has no upper bound.
            pendingRows = new ArrayList<>();
        }
        pendingRows.add(row);
        if (pendingRows.size() < batchSize()) {
            return Collections.emptyList();
        }
        return inferPendingRows();
    }

    /** Sends the partial batch; called by the engine before a checkpoint, flush or end of input. */
    @Override
    public List<SeaTunnelRow> flush() {
        if (pendingRows == null || pendingRows.isEmpty()) {
            return Collections.emptyList();
        }
        return inferPendingRows();
    }

    /**
     * One request for every pending row. The model has to answer with one value per row; when it
     * does not, or when the response cannot be parsed, the rows are sent one by one so a model that
     * breaks the array contract neither fails nor misaligns the whole batch.
     */
    private List<SeaTunnelRow> inferPendingRows() {
        List<SeaTunnelRow> rows = new ArrayList<>(pendingRows);
        pendingRows.clear();
        tryOpen();
        // Makes sure the output column index and row container exist before rows are built.
        getProducedCatalogTable();
        List<String> values = null;
        String fallbackReason = null;
        try {
            values = model.inference(rows);
            if (values == null || values.size() != rows.size()) {
                fallbackReason =
                        String.format(
                                "the model answered %d values for %d rows",
                                values == null ? 0 : values.size(), rows.size());
                values = null;
            }
        } catch (ModelInvocationException e) {
            if (e.getErrorType() != ModelInvocationErrorType.RESPONSE_PARSE_ERROR
                    && e.getErrorType() != ModelInvocationErrorType.RESPONSE_COUNT_MISMATCH) {
                throw inferenceFailure(e, ModelInvocationErrorType.UNKNOWN_REMOTE_ERROR);
            }
            fallbackReason = e.getErrorType().name();
        } catch (Exception failure) {
            throw inferenceFailure(failure, ModelInvocationErrorType.UNKNOWN_REMOTE_ERROR);
        }
        List<SeaTunnelRow> outputs = new ArrayList<>(rows.size());
        if (values == null) {
            log.warn(
                    "LLM batch of {} rows falls back to one request per row because {}",
                    rows.size(),
                    fallbackReason);
            // A row that fails here fails the job. The engine only knows the row that triggered
            // the batch, so a failure of an earlier row must never be routed as a row error:
            // the other rows of the batch would be lost.
            for (SeaTunnelRow row : rows) {
                SeaTunnelRow output = map(row);
                if (output != null) {
                    outputs.add(output);
                }
            }
            return outputs;
        }
        for (int i = 0; i < rows.size(); i++) {
            SeaTunnelRow row = rows.get(i);
            Object value = convertOutput(Collections.singletonList(values.get(i)));
            SeaTunnelRow output = getRowContainerGenerator().apply(row);
            output.setField(getFieldIndex(), value);
            outputs.add(output);
        }
        return outputs;
    }

    private void tryOpen() {
        if (model == null) {
            open();
        }
    }

    @Override
    public String getPluginName() {
        return "LLM";
    }

    @Override
    public void open() {
        try {
            initializeModel();
        } catch (Exception failure) {
            throw inferenceFailure(failure, ModelInvocationErrorType.CONFIGURATION_ERROR);
        }
    }

    private void initializeModel() {
        ModelProvider provider = config.get(ModelTransformConfig.MODEL_PROVIDER);
        switch (provider) {
            case CUSTOM:
                // load custom_config from the configuration
                ReadonlyConfig customConfig =
                        config.getOptional(ModelTransformConfig.CustomRequestConfig.CUSTOM_CONFIG)
                                .map(ReadonlyConfig::fromMap)
                                .orElseThrow(
                                        () ->
                                                new IllegalArgumentException(
                                                        "Custom config can't be null"));
                model =
                        new CustomModel(
                                inputCatalogTable.getSeaTunnelRowType(),
                                outputDataType.getSqlType(),
                                config.get(LLMTransformConfig.INFERENCE_COLUMNS),
                                config.get(LLMTransformConfig.PROMPT),
                                config.get(LLMTransformConfig.MODEL),
                                provider.usedLLMPath(config.get(LLMTransformConfig.API_PATH)),
                                customConfig.get(
                                        LLMTransformConfig.CustomRequestConfig
                                                .CUSTOM_REQUEST_HEADERS),
                                customConfig.get(
                                        LLMTransformConfig.CustomRequestConfig.CUSTOM_REQUEST_BODY),
                                customConfig.get(
                                        LLMTransformConfig.CustomRequestConfig
                                                .CUSTOM_RESPONSE_PARSE));
                break;
            case MICROSOFT:
                model =
                        new MicrosoftModel(
                                inputCatalogTable.getSeaTunnelRowType(),
                                outputDataType.getSqlType(),
                                config.get(LLMTransformConfig.INFERENCE_COLUMNS),
                                config.get(LLMTransformConfig.PROMPT),
                                config.get(LLMTransformConfig.MODEL),
                                config.get(LLMTransformConfig.API_KEY),
                                provider.usedLLMPath(config.get(LLMTransformConfig.API_PATH)));
                break;
            case DEEPSEEK:
            case OPENAI:
            case DOUBAO:
            case ZHIPU:
                model =
                        new OpenAIModel(
                                inputCatalogTable.getSeaTunnelRowType(),
                                outputDataType.getSqlType(),
                                config.get(LLMTransformConfig.INFERENCE_COLUMNS),
                                config.get(LLMTransformConfig.PROMPT),
                                config.get(LLMTransformConfig.MODEL),
                                config.get(LLMTransformConfig.API_KEY),
                                provider.usedLLMPath(config.get(LLMTransformConfig.API_PATH)));
                break;
            case KIMIAI:
                model =
                        new KimiAIModel(
                                inputCatalogTable.getSeaTunnelRowType(),
                                outputDataType.getSqlType(),
                                config.get(LLMTransformConfig.INFERENCE_COLUMNS),
                                config.get(LLMTransformConfig.PROMPT),
                                config.get(LLMTransformConfig.MODEL),
                                config.get(LLMTransformConfig.API_KEY),
                                provider.usedLLMPath(config.get(LLMTransformConfig.API_PATH)));
                break;
            case QIANFAN:
            default:
                throw new IllegalArgumentException("Unsupported model provider: " + provider);
        }
    }

    @Override
    protected Object getOutputFieldValue(SeaTunnelRowAccessor inputRow) {
        tryOpen();
        SeaTunnelRow seaTunnelRow = new SeaTunnelRow(inputRow.getFields());
        List<String> values;
        try {
            values = model.inference(Collections.singletonList(seaTunnelRow));
        } catch (Exception e) {
            throw inferenceFailure(e, ModelInvocationErrorType.UNKNOWN_REMOTE_ERROR);
        }
        return convertOutput(values);
    }

    /** Converts the model's answer for one row into the output column's type. */
    private Object convertOutput(List<String> values) {
        // Keep validation outside legacy error wrapping so rejected output does not expose the row.
        if (strictBooleanOutput && outputDataType.getSqlType() == SqlType.BOOLEAN) {
            return parseStrictBooleanOutput(values);
        }
        try {
            switch (outputDataType.getSqlType()) {
                case STRING:
                    return String.valueOf(values.get(0));
                case INT:
                    return Integer.parseInt(values.get(0));
                case BIGINT:
                    return Long.parseLong(values.get(0));
                case DOUBLE:
                    return Double.parseDouble(values.get(0));
                case BOOLEAN:
                    return Boolean.parseBoolean(values.get(0));
                default:
                    throw new IllegalArgumentException(
                            "Unsupported output data type: " + outputDataType);
            }
        } catch (Exception e) {
            throw inferenceFailure(e, ModelInvocationErrorType.RESPONSE_PARSE_ERROR);
        }
    }

    private boolean parseStrictBooleanOutput(List<String> values) {
        String value = values != null && values.size() == 1 ? values.get(0) : null;
        if ("true".equalsIgnoreCase(value)) {
            return true;
        }
        if ("false".equalsIgnoreCase(value)) {
            return false;
        }
        throw TransformCommonError.validationFailed(
                "LLM strict_boolean_output requires exactly one non-null true or false result "
                        + "for output_data_type=BOOLEAN, without surrounding whitespace");
    }

    private RuntimeException inferenceFailure(
            Exception failure, ModelInvocationErrorType fallback) {
        String providerName = "UNKNOWN";
        String modelName = null;
        try {
            ModelProvider provider = config.get(ModelTransformConfig.MODEL_PROVIDER);
            providerName = provider.name();
            // A custom provider accepts arbitrary authentication headers and request parameters.
            if (provider != ModelProvider.CUSTOM) {
                modelName = config.getOptional(LLMTransformConfig.MODEL).orElse(null);
                String apiKey = config.getOptional(LLMTransformConfig.API_KEY).orElse(null);
                if (containsCredential(modelName, apiKey)) {
                    modelName = null;
                }
            }
        } catch (Exception ignored) {
            // Invalid configuration must not escape again while building its diagnostic.
            modelName = null;
        }
        return new RuntimeException(
                "LLM inference failed",
                LLMDiagnostics.sanitize(failure, providerName, modelName, fallback));
    }

    private static boolean containsCredential(String modelName, String credential) {
        return modelName != null
                && credential != null
                && !credential.isEmpty()
                && modelName.contains(credential);
    }

    @Override
    protected Column getOutputColumn() {
        String customFieldName = config.get(LLMTransformConfig.OUTPUT_COLUMN_NAME);
        String[] fieldNames = inputCatalogTable.getTableSchema().getFieldNames();
        boolean isExist = Arrays.asList(fieldNames).contains(customFieldName);
        if (isExist) {
            throw new IllegalArgumentException(
                    String.format("llm inference field name %s already exists", customFieldName));
        }
        return PhysicalColumn.of(
                customFieldName, outputDataType, (Long) null, true, null, "Output column of LLM");
    }

    @SneakyThrows
    @Override
    public void close() {
        if (pendingRows != null && !pendingRows.isEmpty()) {
            // Engines flush before closing; an input cut short (a Spark limit, a cancelled job)
            // can still leave rows here, and they cannot be emitted from close().
            log.warn(
                    "LLM transform closed with {} rows still held; they were not sent to the model",
                    pendingRows.size());
            pendingRows.clear();
        }
        if (model != null) {
            model.close();
        }
    }
}
