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

package org.apache.seatunnel.connectors.seatunnel.file.writer;

import org.apache.seatunnel.shade.com.typesafe.config.Config;
import org.apache.seatunnel.shade.com.typesafe.config.ConfigFactory;

import org.apache.seatunnel.api.configuration.ReadonlyConfig;
import org.apache.seatunnel.api.sink.DataSaveMode;
import org.apache.seatunnel.api.table.type.BasicType;
import org.apache.seatunnel.api.table.type.SeaTunnelDataType;
import org.apache.seatunnel.api.table.type.SeaTunnelRowType;
import org.apache.seatunnel.connectors.seatunnel.file.exception.FileConnectorException;
import org.apache.seatunnel.connectors.seatunnel.file.sink.config.FileSinkConfig;

import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import java.io.File;
import java.net.URL;
import java.nio.file.Paths;
import java.util.List;

public class FileSinkConfigTest {

    @Test
    public void testConfigInit() throws Exception {
        URL conf = FileSinkConfigTest.class.getResource("/test_write_hdfs.conf");
        Assertions.assertNotNull(conf);
        String confPath = Paths.get(conf.toURI()).toString();
        Config config = ConfigFactory.parseFile(new File(confPath));

        SeaTunnelRowType rowType =
                new SeaTunnelRowType(
                        new String[] {"data", "ts"},
                        new SeaTunnelDataType[] {BasicType.STRING_TYPE, BasicType.STRING_TYPE});
        Assertions.assertDoesNotThrow(
                () -> new FileSinkConfig(ReadonlyConfig.fromConfig(config), rowType));
    }

    @Test
    public void testConfigInitDefault() throws Exception {
        URL conf = FileSinkConfigTest.class.getResource("/test_write_hdfs_default_format.conf");
        Assertions.assertNotNull(conf);
        String confPath = Paths.get(conf.toURI()).toString();
        Config config = ConfigFactory.parseFile(new File(confPath));

        SeaTunnelRowType rowType =
                new SeaTunnelRowType(
                        new String[] {"data", "ts"},
                        new SeaTunnelDataType[] {BasicType.STRING_TYPE, BasicType.STRING_TYPE});
        Assertions.assertDoesNotThrow(
                () -> new FileSinkConfig(ReadonlyConfig.fromConfig(config), rowType));
    }

    @Test
    public void testSinkColumnsGreaterThanSource() throws Exception {
        URL conf = FileSinkConfigTest.class.getResource("/test_write_hive.conf");
        Assertions.assertNotNull(conf);
        String confPath = Paths.get(conf.toURI()).toString();
        Config config = ConfigFactory.parseFile(new File(confPath));

        SeaTunnelRowType seaTunnelRowTypeInfo =
                new SeaTunnelRowType(
                        new String[] {"name", "age", "address"},
                        new SeaTunnelDataType[] {
                            BasicType.STRING_TYPE, BasicType.INT_TYPE, BasicType.STRING_TYPE
                        });
        FileSinkConfig fileSinkConfig =
                new FileSinkConfig(ReadonlyConfig.fromConfig(config), seaTunnelRowTypeInfo);
        List<Integer> sinkColumnsIndexInRow = fileSinkConfig.getSinkColumnsIndexInRow();
        Assertions.assertEquals(
                sinkColumnsIndexInRow.size(), seaTunnelRowTypeInfo.getFieldNames().length);
    }

    @ParameterizedTest
    @ValueSource(strings = {"", "sink_columns = [data, Missing, ts]"})
    public void testMissingPartitionFieldFailsDuringInitialization(String sinkColumns) {
        Config config =
                ConfigFactory.parseString(
                        "path = \"/data/test\"\n"
                                + sinkColumns
                                + "\n"
                                + "partition_by = [Missing, ts]");

        FileConnectorException error =
                Assertions.assertThrows(
                        FileConnectorException.class,
                        () -> new FileSinkConfig(ReadonlyConfig.fromConfig(config), newRowType()));
        Assertions.assertTrue(error.getMessage().contains("Missing"), error.getMessage());
    }

    @Test
    void shouldRejectAmbiguousPartitionColumn() {
        SeaTunnelRowType rowType =
                new SeaTunnelRowType(
                        new String[] {"id", "Region", "region"},
                        new SeaTunnelDataType[] {
                            BasicType.INT_TYPE, BasicType.STRING_TYPE, BasicType.STRING_TYPE
                        });
        Config config =
                ConfigFactory.parseString(
                        "path = \"/data/test\"\nsink_columns = [id, REGION]\npartition_by = [REGION]");
        FileConnectorException error =
                Assertions.assertThrows(
                        FileConnectorException.class,
                        () -> new FileSinkConfig(ReadonlyConfig.fromConfig(config), rowType));
        Assertions.assertTrue(error.getMessage().contains("REGION"), error.getMessage());
        Assertions.assertTrue(error.getMessage().contains("ambiguous"), error.getMessage());
    }

    @Test
    public void testDataSaveModeExplicitlyConfigured() {
        SeaTunnelRowType rowType = newRowType();
        FileSinkConfig defaultConfig =
                new FileSinkConfig(
                        ReadonlyConfig.fromConfig(
                                ConfigFactory.parseString("path = \"/data/test\"")),
                        rowType);
        FileSinkConfig explicitConfig =
                new FileSinkConfig(
                        ReadonlyConfig.fromConfig(
                                ConfigFactory.parseString(
                                        "path = \"/data/test\"\ndata_save_mode = \"APPEND_DATA\"")),
                        rowType);

        Assertions.assertEquals(DataSaveMode.APPEND_DATA, defaultConfig.getDataSaveMode());
        Assertions.assertFalse(defaultConfig.isDataSaveModeExplicitlyConfigured());
        Assertions.assertTrue(explicitConfig.isDataSaveModeExplicitlyConfigured());
    }

    private static SeaTunnelRowType newRowType() {
        return new SeaTunnelRowType(
                new String[] {"data", "ts"},
                new SeaTunnelDataType[] {BasicType.STRING_TYPE, BasicType.STRING_TYPE});
    }
}
