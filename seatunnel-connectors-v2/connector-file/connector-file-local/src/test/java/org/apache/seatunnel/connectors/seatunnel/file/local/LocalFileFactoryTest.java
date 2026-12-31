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

package org.apache.seatunnel.connectors.seatunnel.file.local;

import org.apache.seatunnel.api.configuration.ReadonlyConfig;
import org.apache.seatunnel.api.configuration.util.ConfigValidator;
import org.apache.seatunnel.api.configuration.util.OptionRule;
import org.apache.seatunnel.api.configuration.util.OptionValidationException;
import org.apache.seatunnel.api.configuration.util.RequiredOption;
import org.apache.seatunnel.connectors.seatunnel.file.config.CompressFormat;
import org.apache.seatunnel.connectors.seatunnel.file.config.FileBaseOptions;
import org.apache.seatunnel.connectors.seatunnel.file.config.FileBaseSinkOptions;
import org.apache.seatunnel.connectors.seatunnel.file.config.FileBaseSourceOptions;
import org.apache.seatunnel.connectors.seatunnel.file.local.sink.LocalFileSinkFactory;
import org.apache.seatunnel.connectors.seatunnel.file.local.source.LocalFileSourceFactory;

import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import java.util.Collections;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.Map;

class LocalFileFactoryTest {

    @ParameterizedTest
    @ValueSource(strings = {"NONE", "LZO", "SNAPPY", "LZ4", "ZLIB", "ZSTD", "zstd"})
    void orcSinkAcceptsSupportedCompression(String codec) {
        Map<String, Object> config = sinkConfig("orc", codec);
        Assertions.assertDoesNotThrow(
                () -> validate(config, new LocalFileSinkFactory().optionRule()));
    }

    @ParameterizedTest
    @ValueSource(strings = {"GZIP", "BROTLI"})
    void orcSinkRejectsUnsupportedCompression(String codec) {
        Assertions.assertThrows(
                OptionValidationException.class,
                () -> validate(sinkConfig("orc", codec), new LocalFileSinkFactory().optionRule()));
    }

    @Test
    void compressionDefaultsAndOtherFormatsAreUnchanged() {
        Map<String, Object> config = sinkConfig("orc", "NONE");
        config.remove(FileBaseSinkOptions.COMPRESS_CODEC.key());
        Assertions.assertDoesNotThrow(
                () -> validate(config, new LocalFileSinkFactory().optionRule()));
        Assertions.assertEquals(
                CompressFormat.NONE,
                ReadonlyConfig.fromMap(config).get(FileBaseSinkOptions.COMPRESS_CODEC));
        Assertions.assertDoesNotThrow(
                () ->
                        validate(
                                sinkConfig("parquet", "ZSTD"),
                                new LocalFileSinkFactory().optionRule()));
        Assertions.assertThrows(
                OptionValidationException.class,
                () ->
                        validate(
                                sinkConfig("text", "ZSTD"),
                                new LocalFileSinkFactory().optionRule()));
    }

    private static Map<String, Object> sinkConfig(String format, String codec) {
        Map<String, Object> config = new HashMap<>();
        config.put(FileBaseOptions.FILE_PATH.key(), "/sink");
        config.put(FileBaseSinkOptions.FILE_FORMAT_TYPE.key(), format);
        config.put(FileBaseSinkOptions.COMPRESS_CODEC.key(), codec);
        return config;
    }

    @Test
    void optionRule() {
        Assertions.assertNotNull((new LocalFileSinkFactory()).optionRule());
        OptionRule optionRule = (new LocalFileSourceFactory()).optionRule();
        Assertions.assertNotNull(optionRule);
        Assertions.assertTrue(
                optionRule.getOptionalOptions().contains(FileBaseSourceOptions.SYNC_MODE));
        Assertions.assertTrue(
                optionRule.getOptionalOptions().contains(FileBaseSourceOptions.TARGET_HADOOP_CONF));
        Assertions.assertTrue(
                optionRule.getOptionalOptions().contains(FileBaseSourceOptions.UPDATE_STRATEGY));
        Assertions.assertTrue(
                optionRule.getOptionalOptions().contains(FileBaseSourceOptions.COMPARE_MODE));
        Assertions.assertTrue(
                optionRule
                        .getOptionalOptions()
                        .contains(FileBaseSourceOptions.UPDATE_COMPARE_PARALLELISM));
        Assertions.assertTrue(
                optionRule
                        .getOptionalOptions()
                        .contains(FileBaseSourceOptions.UPDATE_COMPARE_BULK_THRESHOLD));
        Assertions.assertTrue(
                optionRule.getOptionalOptions().contains(FileBaseSourceOptions.DISCOVERY_MODE));
        Assertions.assertTrue(
                optionRule.getOptionalOptions().contains(FileBaseSourceOptions.SCAN_INTERVAL));
        Assertions.assertTrue(
                optionRule.getOptionalOptions().contains(FileBaseSourceOptions.START_MODE));
        Assertions.assertTrue(
                optionRule.getOptionalOptions().contains(FileBaseSourceOptions.POST_SYNC_ACTION));
        Assertions.assertTrue(
                optionRule
                        .getOptionalOptions()
                        .contains(FileBaseSourceOptions.EXCEL_USE_HEADER_LINE));
        Assertions.assertTrue(
                optionRule.getOptionalOptions().contains(FileBaseSourceOptions.BACKUP_PATH));
        Assertions.assertTrue(
                optionRule.getOptionalOptions().contains(FileBaseSourceOptions.RETENTION_MAX_AGE));
        Assertions.assertTrue(
                optionRule
                        .getOptionalOptions()
                        .contains(FileBaseSourceOptions.RETENTION_CHECK_INTERVAL));
        Assertions.assertTrue(
                optionRule.getRequiredOptions().stream()
                        .filter(RequiredOption.ConditionalRequiredOptions.class::isInstance)
                        .map(RequiredOption.ConditionalRequiredOptions.class::cast)
                        .anyMatch(
                                required ->
                                        required.getOptions()
                                                .contains(
                                                        FileBaseSourceOptions
                                                                .MARKDOWN_RAG_METADATA_ENABLED)));
    }

    @Test
    void syncUpdateRequiresTargetPath() {
        OptionRule optionRule = (new LocalFileSourceFactory()).optionRule();
        Map<String, Object> config = sourceConfig();
        config.put(FileBaseSourceOptions.SYNC_MODE.key(), "update");

        Assertions.assertThrows(
                OptionValidationException.class, () -> validate(config, optionRule));

        config.put(FileBaseSourceOptions.TARGET_PATH.key(), "/target");
        Assertions.assertDoesNotThrow(() -> validate(config, optionRule));
    }

    @Test
    void postSyncActionValidation() {
        OptionRule optionRule = (new LocalFileSourceFactory()).optionRule();
        Map<String, Object> noneConfig = sourceConfig();
        noneConfig.put(FileBaseSourceOptions.POST_SYNC_ACTION.key(), "none");
        Assertions.assertDoesNotThrow(() -> validate(noneConfig, optionRule));

        noneConfig.put(FileBaseSourceOptions.BACKUP_PATH.key(), "/backup");
        noneConfig.put(FileBaseSourceOptions.RETENTION_MAX_AGE.key(), "7D");
        noneConfig.put(FileBaseSourceOptions.RETENTION_CHECK_INTERVAL.key(), "1H");
        Assertions.assertDoesNotThrow(() -> validate(noneConfig, optionRule));

        Map<String, Object> backupConfig = sourceConfig();
        backupConfig.put(FileBaseSourceOptions.POST_SYNC_ACTION.key(), "backup");
        Assertions.assertThrows(
                OptionValidationException.class, () -> validate(backupConfig, optionRule));

        backupConfig.put(FileBaseSourceOptions.BACKUP_PATH.key(), "/backup");
        Assertions.assertDoesNotThrow(() -> validate(backupConfig, optionRule));
    }

    @Test
    void consumedOptionsAcceptedByValidateUnknownKeys() {
        // These 7 options are consumed by AbstractReadStrategy / CsvReadStrategy /
        // BinaryReadStrategy at runtime. They MUST be declared in the factory's
        // optionRule() so that ConfigValidator.validateUnknownKeys (called by
        // --check / --dry-run at SeaTunnelConfValidateCommand:325) does not
        // reject them as "unknown option keys".
        Map<String, Object> consumedOptions = new LinkedHashMap<>();
        consumedOptions.put(
                FileBaseSourceOptions.READ_PARTITIONS.key(),
                Collections.singletonList("year=2024"));
        consumedOptions.put(FileBaseSourceOptions.CSV_USE_HEADER_LINE.key(), true);
        consumedOptions.put(FileBaseSourceOptions.BINARY_CHUNK_SIZE.key(), 2048);
        consumedOptions.put(FileBaseSourceOptions.BINARY_COMPLETE_FILE_MODE.key(), true);
        consumedOptions.put(
                FileBaseSourceOptions.FILE_FILTER_MODIFIED_START.key(), "2024-01-01 00:00:00");
        consumedOptions.put(
                FileBaseSourceOptions.FILE_FILTER_MODIFIED_END.key(), "2024-12-31 23:59:59");
        consumedOptions.put(FileBaseSourceOptions.SORT_FILES_BY_MOD_TIME.key(), true);

        OptionRule optionRule = (new LocalFileSourceFactory()).optionRule();

        for (Map.Entry<String, Object> entry : consumedOptions.entrySet()) {
            Map<String, Object> config = sourceConfig();
            config.put(entry.getKey(), entry.getValue());

            Assertions.assertDoesNotThrow(
                    () ->
                            ConfigValidator.validateUnknownKeys(
                                    ReadonlyConfig.fromMap(config), optionRule, "LocalFile"),
                    "validateUnknownKeys should accept declared option: " + entry.getKey());
        }
    }

    @Test
    void sinkConsumedOptionsAreDeclared() {
        // Options the file sink reads. --check and --dry-run reject keys the rule does not
        // declare (ConfigValidator#validateUnknownKeys).
        Map<String, Object> config = new HashMap<>();
        config.put(FileBaseSinkOptions.CSV_STRING_QUOTE_MODE.key(), "ALL");
        config.put(FileBaseSinkOptions.SHEET_NAME.key(), "sheet");
        config.put(FileBaseSinkOptions.SHEET_MAX_ROWS.key(), 1000);
        config.put(FileBaseSinkOptions.MAX_ROWS_IN_MEMORY.key(), 100);
        config.put(FileBaseSinkOptions.MERGE_UPDATE_EVENT.key(), true);
        config.put(FileBaseSinkOptions.SCHEMA_EVOLUTION_ENABLED.key(), true);
        OptionRule optionRule = new LocalFileSinkFactory().optionRule();
        Assertions.assertDoesNotThrow(
                () ->
                        ConfigValidator.validateUnknownKeys(
                                ReadonlyConfig.fromMap(config), optionRule, "LocalFile"));

        // A misspelled key is still rejected
        config.put("csv_string_quote_mod", "ALL");
        OptionValidationException exception =
                Assertions.assertThrows(
                        OptionValidationException.class,
                        () ->
                                ConfigValidator.validateUnknownKeys(
                                        ReadonlyConfig.fromMap(config), optionRule, "LocalFile"));
        Assertions.assertTrue(exception.getMessage().contains("[csv_string_quote_mod]"));
    }

    @Test
    void sinkFormatOptionsPassValidation() {
        OptionRule optionRule = new LocalFileSinkFactory().optionRule();

        Map<String, Object> csv = sinkConfig("csv");
        csv.put(FileBaseSinkOptions.CSV_STRING_QUOTE_MODE.key(), "ALL");
        Assertions.assertDoesNotThrow(() -> validate(csv, optionRule));

        Map<String, Object> excel = sinkConfig("excel");
        excel.put(FileBaseSinkOptions.SHEET_NAME.key(), "sheet");
        excel.put(FileBaseSinkOptions.SHEET_MAX_ROWS.key(), 1000);
        excel.put(FileBaseSinkOptions.MAX_ROWS_IN_MEMORY.key(), 100);
        excel.put(FileBaseSinkOptions.SCHEMA_EVOLUTION_ENABLED.key(), true);
        Assertions.assertDoesNotThrow(() -> validate(excel, optionRule));

        Map<String, Object> canalJson = sinkConfig("canal_json");
        canalJson.put(FileBaseSinkOptions.MERGE_UPDATE_EVENT.key(), true);
        Assertions.assertDoesNotThrow(() -> validate(canalJson, optionRule));

        // sheet_name and max_rows_in_memory have no default, so they must stay optional
        Assertions.assertDoesNotThrow(() -> validate(sinkConfig("excel"), optionRule));
    }

    private static Map<String, Object> sinkConfig(String format) {
        Map<String, Object> config = new HashMap<>();
        config.put(FileBaseOptions.FILE_PATH.key(), "/sink");
        config.put(FileBaseSinkOptions.FILE_FORMAT_TYPE.key(), format);
        return config;
    }

    private static Map<String, Object> sourceConfig() {
        Map<String, Object> config = new HashMap<>();
        config.put(FileBaseOptions.FILE_PATH.key(), "/source");
        return config;
    }

    private static void validate(Map<String, Object> config, OptionRule optionRule) {
        ConfigValidator.of(ReadonlyConfig.fromMap(config)).validate(optionRule);
    }
}
