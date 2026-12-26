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

package org.apache.seatunnel.connectors.seatunnel.file.obs;

import org.apache.seatunnel.api.configuration.ReadonlyConfig;
import org.apache.seatunnel.api.configuration.util.ConfigValidator;
import org.apache.seatunnel.api.configuration.util.OptionRule;
import org.apache.seatunnel.api.configuration.util.OptionValidationException;
import org.apache.seatunnel.connectors.seatunnel.file.config.FileBaseOptions;
import org.apache.seatunnel.connectors.seatunnel.file.config.FileBaseSinkOptions;
import org.apache.seatunnel.connectors.seatunnel.file.config.FileBaseSourceOptions;
import org.apache.seatunnel.connectors.seatunnel.file.obs.config.ObsFileSinkOptions;
import org.apache.seatunnel.connectors.seatunnel.file.obs.sink.ObsFileSinkFactory;
import org.apache.seatunnel.connectors.seatunnel.file.obs.source.ObsFileSourceFactory;

import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

import java.util.Collections;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.Map;

public class ObsFileFactoryTest {

    @Test
    void optionRule() {
        OptionRule optionRule = (new ObsFileSourceFactory()).optionRule();
        Assertions.assertNotNull(optionRule);
        Assertions.assertNotNull((new ObsFileSinkFactory()).optionRule());
    }

    @Test
    void consumedOptionsAcceptedByValidateUnknownKeys() {
        // These options are consumed by AbstractReadStrategy / CsvReadStrategy /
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
        consumedOptions.put(FileBaseSourceOptions.COMPRESS_CODEC.key(), "gzip");
        consumedOptions.put(FileBaseSourceOptions.ARCHIVE_COMPRESS_CODEC.key(), "zip");

        OptionRule optionRule = (new ObsFileSourceFactory()).optionRule();

        for (Map.Entry<String, Object> entry : consumedOptions.entrySet()) {
            Map<String, Object> config = sourceConfig();
            config.put(entry.getKey(), entry.getValue());

            Assertions.assertDoesNotThrow(
                    () ->
                            ConfigValidator.validateUnknownKeys(
                                    ReadonlyConfig.fromMap(config), optionRule, "ObsFile"),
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
        config.put(FileBaseSinkOptions.TMP_PATH.key(), "/tmp/seatunnel");
        config.put(FileBaseSinkOptions.ENCODING.key(), "UTF-8");
        config.put(FileBaseSinkOptions.ENABLE_HEADER_WRITE.key(), true);
        config.put(FileBaseSinkOptions.XML_USE_ATTR_FORMAT.key(), true);
        config.put(FileBaseSinkOptions.XML_ROOT_TAG.key(), "RECORDS");
        config.put(FileBaseSinkOptions.XML_ROW_TAG.key(), "RECORD");
        config.put(FileBaseSinkOptions.PARQUET_AVRO_WRITE_TIMESTAMP_AS_INT96.key(), true);
        config.put(
                FileBaseSinkOptions.PARQUET_AVRO_WRITE_FIXED_AS_INT96.key(),
                Collections.singletonList("c_bytes"));
        OptionRule optionRule = new ObsFileSinkFactory().optionRule();
        Assertions.assertDoesNotThrow(
                () ->
                        ConfigValidator.validateUnknownKeys(
                                ReadonlyConfig.fromMap(config), optionRule, "ObsFile"));

        // A misspelled key is still rejected
        config.put("csv_string_quote_mod", "ALL");
        OptionValidationException exception =
                Assertions.assertThrows(
                        OptionValidationException.class,
                        () ->
                                ConfigValidator.validateUnknownKeys(
                                        ReadonlyConfig.fromMap(config), optionRule, "ObsFile"));
        Assertions.assertTrue(exception.getMessage().contains("[csv_string_quote_mod]"));
    }

    @Test
    void sinkFormatOptionsPassValidation() {
        OptionRule optionRule = new ObsFileSinkFactory().optionRule();

        Map<String, Object> csv = sinkConfig("csv");
        csv.put(FileBaseSinkOptions.ENABLE_HEADER_WRITE.key(), true);
        csv.put(FileBaseSinkOptions.CSV_STRING_QUOTE_MODE.key(), "ALL");
        Assertions.assertDoesNotThrow(() -> validate(csv, optionRule));

        Map<String, Object> parquet = sinkConfig("parquet");
        parquet.put(FileBaseSinkOptions.PARQUET_AVRO_WRITE_TIMESTAMP_AS_INT96.key(), true);
        Assertions.assertDoesNotThrow(() -> validate(parquet, optionRule));

        // Like the other file sinks, xml needs xml_use_attr_format (the sink fails without it)
        Map<String, Object> xml = sinkConfig("xml");
        Assertions.assertThrows(OptionValidationException.class, () -> validate(xml, optionRule));
        xml.put(FileBaseSinkOptions.XML_USE_ATTR_FORMAT.key(), true);
        Assertions.assertDoesNotThrow(() -> validate(xml, optionRule));
    }

    private static Map<String, Object> sinkConfig(String format) {
        Map<String, Object> config = new HashMap<>();
        config.put(FileBaseOptions.FILE_PATH.key(), "/sink");
        config.put(ObsFileSinkOptions.BUCKET.key(), "obs://bucket");
        config.put(ObsFileSinkOptions.ACCESS_KEY.key(), "access_key");
        config.put(ObsFileSinkOptions.ACCESS_SECRET.key(), "access_secret");
        config.put(ObsFileSinkOptions.ENDPOINT.key(), "endpoint");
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
