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

package org.apache.seatunnel.connectors.seatunnel.fake.source;

import org.apache.seatunnel.shade.com.typesafe.config.Config;
import org.apache.seatunnel.shade.com.typesafe.config.ConfigFactory;

import org.apache.seatunnel.api.configuration.ReadonlyConfig;
import org.apache.seatunnel.api.options.EnvCommonOptions;
import org.apache.seatunnel.api.table.catalog.CatalogTableUtil;
import org.apache.seatunnel.api.table.catalog.TablePath;
import org.apache.seatunnel.api.table.type.BasicType;
import org.apache.seatunnel.api.table.type.LocalTimeType;
import org.apache.seatunnel.api.table.type.RowKind;
import org.apache.seatunnel.api.table.type.SeaTunnelDataType;
import org.apache.seatunnel.api.table.type.SeaTunnelRow;
import org.apache.seatunnel.api.table.type.SeaTunnelRowType;
import org.apache.seatunnel.api.table.type.VectorType;
import org.apache.seatunnel.common.exception.CommonErrorCodeDeprecated;
import org.apache.seatunnel.connectors.seatunnel.fake.config.FakeConfig;
import org.apache.seatunnel.connectors.seatunnel.fake.config.MultipleTableFakeSourceConfig;
import org.apache.seatunnel.connectors.seatunnel.fake.exception.FakeConnectorException;

import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.ValueSource;

import java.io.File;
import java.io.FileNotFoundException;
import java.net.URISyntaxException;
import java.net.URL;
import java.nio.ByteBuffer;
import java.nio.file.Paths;
import java.time.LocalDate;
import java.time.LocalDateTime;
import java.time.LocalTime;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.stream.Collectors;

public class FakeDataGeneratorTest {

    @ParameterizedTest
    @CsvSource({"tinyint, -128, 127", "smallint, -32768, 32767"})
    void template_validList_preservesAllCandidates(String type, int min, int max) {
        FakeConfig config = FakeConfig.buildWithConfig(templateConfig(type, min + ", 0, " + max));
        List<Integer> candidates =
                "tinyint".equals(type) ? config.getTinyintTemplate() : config.getSmallintTemplate();
        Assertions.assertEquals(List.of(min, 0, max), candidates);
    }

    @ParameterizedTest
    @CsvSource({"-128, -32768", "-1, -1", "0, 0", "42, 1234", "127, 32767"})
    void template_singleCandidates_preserveValuesAndTypes(byte tiny, short small) {
        Config config =
                ConfigFactory.parseString(
                        "schema { fields { t = tinyint, s = smallint } }\n"
                                + "tinyint.fake.mode = template\ntinyint.template = ["
                                + tiny
                                + "]\n"
                                + "smallint.fake.mode = template\nsmallint.template = ["
                                + small
                                + "]");
        FakeConfig fakeConfig = FakeConfig.buildWithConfig(ReadonlyConfig.fromConfig(config));
        List<SeaTunnelRow> rows = new FakeDataGenerator(fakeConfig, null).generateFakedRows(1);
        Assertions.assertEquals(1, rows.size());
        Assertions.assertArrayEquals(new Object[] {tiny, small}, rows.get(0).getFields());
    }

    @ParameterizedTest
    @ValueSource(strings = {"", "tinyint.fake.mode = range\nsmallint.fake.mode = range\n"})
    void rangeMode_emptyTemplates_generateConfiguredValues(String modes) {
        Config config =
                ConfigFactory.parseString(
                        modes
                                + "schema { fields { t = tinyint, s = smallint } }\n"
                                + "tinyint.template = []\ntinyint.min = 7\ntinyint.max = 7\n"
                                + "smallint.template = []\nsmallint.min = 1234\nsmallint.max = 1234");
        FakeConfig fakeConfig = FakeConfig.buildWithConfig(ReadonlyConfig.fromConfig(config));
        List<SeaTunnelRow> rows = new FakeDataGenerator(fakeConfig, null).generateFakedRows(1);
        Assertions.assertEquals(1, rows.size());
        Assertions.assertArrayEquals(
                new Object[] {(byte) 7, (short) 1234}, rows.get(0).getFields());
    }

    @ParameterizedTest
    @CsvSource({"tinyint, smallint, -1, 7", "smallint, tinyint, 7, -1"})
    void mixedModes_onlyTemplateRequiresValues(String type, String range, byte t, short s) {
        String schema = "schema { fields { t=tinyint, s=smallint } }\n";
        String bounds = "%1$s.fake.mode=range\n%1$s.template=[]\n%1$s.min=7\n%1$s.max=7\n";
        String template = "%1$s.fake.mode=template\n%1$s.template=";
        String prefix = schema + String.format(bounds, range) + String.format(template, type);
        Config valid = ConfigFactory.parseString(prefix + "[-1]");
        FakeConfig cfg = FakeConfig.buildWithConfig(ReadonlyConfig.fromConfig(valid));
        List<SeaTunnelRow> rows = new FakeDataGenerator(cfg, null).generateFakedRows(1);
        Assertions.assertEquals(1, rows.size());
        Assertions.assertArrayEquals(new Object[] {t, s}, rows.get(0).getFields());
        ReadonlyConfig empty = ReadonlyConfig.fromConfig(ConfigFactory.parseString(prefix + "[]"));
        FakeConnectorException error =
                Assertions.assertThrows(
                        FakeConnectorException.class, () -> FakeConfig.buildWithConfig(empty));
        Assertions.assertSame(
                CommonErrorCodeDeprecated.ILLEGAL_ARGUMENT, error.getSeaTunnelErrorCode());
        Assertions.assertTrue(error.getMessage().contains(type + ".template must not be empty"));
    }

    @ParameterizedTest
    @CsvSource({
        "tinyint, -129, -128, 127",
        "tinyint, 128, -128, 127",
        "smallint, -32769, -32768, 32767",
        "smallint, 32768, -32768, 32767",
        "tinyint, -2147483648, -128, 127",
        "tinyint, 2147483647, -128, 127",
        "smallint, -2147483648, -32768, 32767",
        "smallint, 2147483647, -32768, 32767",
        "tinyint, null, -128, 127",
        "smallint, null, -32768, 32767"
    })
    void template_invalidCandidate_rejectedBeforeSampling(
            String type, String value, int min, int max) {
        for (String candidates : List.of(value, "1, " + value, "0, " + value + ", 1")) {
            ReadonlyConfig config = templateConfig(type, candidates);
            FakeConnectorException error =
                    Assertions.assertThrows(
                            FakeConnectorException.class, () -> FakeConfig.buildWithConfig(config));
            Assertions.assertSame(
                    CommonErrorCodeDeprecated.ILLEGAL_ARGUMENT, error.getSeaTunnelErrorCode());
            Assertions.assertTrue(error.getMessage().contains(type + ".template"));
            Assertions.assertTrue(error.getMessage().contains("value " + value + " "));
            Assertions.assertTrue(error.getMessage().contains("[" + min + ", " + max + "]"));
        }
    }

    @ParameterizedTest
    @CsvSource({"tinyint, 128", "smallint, 32768"})
    void rangeMode_invalidCandidate_rejectedBeforeSampling(String type, int value) {
        String options =
                "schema { fields { v = %1$s } }\n%1$s.fake.mode = range\n%1$s.template = [1, %2$d]";
        ReadonlyConfig config =
                ReadonlyConfig.fromConfig(
                        ConfigFactory.parseString(String.format(options, type, value)));
        FakeConnectorException error =
                Assertions.assertThrows(
                        FakeConnectorException.class, () -> FakeConfig.buildWithConfig(config));
        Assertions.assertSame(
                CommonErrorCodeDeprecated.ILLEGAL_ARGUMENT, error.getSeaTunnelErrorCode());
        Assertions.assertTrue(error.getMessage().contains(type + ".template value " + value));
    }

    @ParameterizedTest
    @ValueSource(strings = {"tinyint", "smallint"})
    void template_emptyList_rejectedBeforeSampling(String type) {
        ReadonlyConfig config = templateConfig(type, "");
        FakeConnectorException error =
                Assertions.assertThrows(
                        FakeConnectorException.class, () -> FakeConfig.buildWithConfig(config));
        Assertions.assertSame(
                CommonErrorCodeDeprecated.ILLEGAL_ARGUMENT, error.getSeaTunnelErrorCode());
        Assertions.assertTrue(error.getMessage().contains(type + ".template must not be empty"));
    }

    @Test
    void multipleTables_invalidSecondTemplate_rejectedBeforeSampling() {
        Config config =
                ConfigFactory.parseString(
                        "tables_configs = [{schema { table=first, fields { v=smallint } }},"
                                + "{schema { table=second, fields { v=smallint } },"
                                + "smallint.fake.mode = template, smallint.template = [1, 32768]}]");
        ReadonlyConfig root = ReadonlyConfig.fromConfig(config);
        FakeConnectorException error =
                Assertions.assertThrows(
                        FakeConnectorException.class,
                        () -> new MultipleTableFakeSourceConfig(root));
        Assertions.assertSame(
                CommonErrorCodeDeprecated.ILLEGAL_ARGUMENT, error.getSeaTunnelErrorCode());
        Assertions.assertTrue(error.getMessage().contains("smallint.template value 32768"));
    }

    private static ReadonlyConfig templateConfig(String type, String candidates) {
        return ReadonlyConfig.fromConfig(
                ConfigFactory.parseString(
                        String.format(
                                "schema { fields { v = %1$s } }\n%1$s.fake.mode = template\n%1$s.template = [%2$s]",
                                type, candidates)));
    }

    @ParameterizedTest
    @CsvSource({"16777217.0, 2, 16777217.0", "16777217.0, , 16777217.0", "1.125, 2, 1.13"})
    public void testDoublePrecision(double bound, Integer scale, double expected) {
        String scaleOption = scale == null ? "" : ", columnScale = " + scale;
        Config config =
                ConfigFactory.parseString(
                        "double.min = "
                                + bound
                                + "\n"
                                + "double.max = "
                                + bound
                                + "\n"
                                + "schema { columns = [{ name = score, type = double"
                                + scaleOption
                                + " }] }");
        FakeConfig fakeConfig = FakeConfig.buildWithConfig(ReadonlyConfig.fromConfig(config));
        FakeDataGenerator generator = new FakeDataGenerator(fakeConfig, null);

        Assertions.assertEquals(
                Double.valueOf(expected), generator.generateFakedRows(1).get(0).getField(0));
    }

    @ParameterizedTest
    @ValueSource(strings = {"complex.schema.conf", "simple.schema.conf"})
    public void testComplexSchemaParse(String conf)
            throws FileNotFoundException, URISyntaxException {
        ReadonlyConfig testConfig = getTestConfigFile(conf);
        SeaTunnelRowType seaTunnelRowType =
                CatalogTableUtil.buildWithConfig(testConfig).getSeaTunnelRowType();
        FakeConfig fakeConfig = FakeConfig.buildWithConfig(testConfig);
        FakeDataGenerator fakeDataGenerator = new FakeDataGenerator(fakeConfig, null);
        List<SeaTunnelRow> seaTunnelRows =
                fakeDataGenerator.generateFakedRows(fakeConfig.getRowNum());
        Assertions.assertNotNull(seaTunnelRows);

        Assertions.assertEquals(seaTunnelRows.size(), 10);
        for (SeaTunnelRow seaTunnelRow : seaTunnelRows) {
            for (int i = 0; i < seaTunnelRowType.getFieldTypes().length; i++) {
                switch (seaTunnelRowType.getFieldType(i).getSqlType()) {
                    case STRING:
                        Assertions.assertEquals(((String) seaTunnelRow.getField(i)).length(), 10);
                        break;
                    case BYTES:
                        Assertions.assertEquals(((byte[]) seaTunnelRow.getField(i)).length, 10);
                        break;
                    case ARRAY:
                        Assertions.assertEquals(((Object[]) seaTunnelRow.getField(i)).length, 10);
                        break;
                    case MAP:
                        Assertions.assertEquals(((Map<?, ?>) seaTunnelRow.getField(i)).size(), 10);
                        break;
                    default:
                        // do nothing
                        break;
                }
            }
        }
    }

    @ParameterizedTest
    @ValueSource(strings = {"fake-data.schema.conf"})
    public void testRowDataParse(String conf) throws FileNotFoundException, URISyntaxException {
        SeaTunnelRow row1 = new SeaTunnelRow(new Object[] {1L, "A", 100});
        row1.setRowKind(RowKind.INSERT);
        row1.setTableId(TablePath.DEFAULT.getFullName());
        SeaTunnelRow row2 = new SeaTunnelRow(new Object[] {2L, "B", 100});
        row2.setRowKind(RowKind.INSERT);
        row2.setTableId(TablePath.DEFAULT.getFullName());
        SeaTunnelRow row3 = new SeaTunnelRow(new Object[] {3L, "C", 100});
        row3.setRowKind(RowKind.INSERT);
        row3.setTableId(TablePath.DEFAULT.getFullName());
        SeaTunnelRow row1UpdateBefore = new SeaTunnelRow(new Object[] {1L, "A", 100});
        row1UpdateBefore.setTableId(TablePath.DEFAULT.getFullName());
        row1UpdateBefore.setRowKind(RowKind.UPDATE_BEFORE);
        SeaTunnelRow row1UpdateAfter = new SeaTunnelRow(new Object[] {1L, "A_1", 100});
        row1UpdateAfter.setTableId(TablePath.DEFAULT.getFullName());
        row1UpdateAfter.setRowKind(RowKind.UPDATE_AFTER);
        SeaTunnelRow row2Delete = new SeaTunnelRow(new Object[] {2L, "B", 100});
        row2Delete.setTableId(TablePath.DEFAULT.getFullName());
        row2Delete.setRowKind(RowKind.DELETE);
        List<SeaTunnelRow> expected =
                Arrays.asList(row1, row2, row3, row1UpdateBefore, row1UpdateAfter, row2Delete);

        ReadonlyConfig testConfig = getTestConfigFile(conf);
        FakeConfig fakeConfig = FakeConfig.buildWithConfig(testConfig);
        FakeDataGenerator fakeDataGenerator = new FakeDataGenerator(fakeConfig, null);
        List<SeaTunnelRow> seaTunnelRows =
                fakeDataGenerator.generateFakedRows(fakeConfig.getRowNum());
        Assertions.assertIterableEquals(expected, seaTunnelRows);
    }

    @ParameterizedTest
    @ValueSource(strings = {"fake-data.schema.conf"})
    public void testCustomRowDataSlice(String conf)
            throws FileNotFoundException, URISyntaxException {
        SeaTunnelRow row3 = new SeaTunnelRow(new Object[] {3L, "C", 100});
        row3.setRowKind(RowKind.INSERT);
        row3.setTableId(TablePath.DEFAULT.getFullName());
        SeaTunnelRow row1UpdateBefore = new SeaTunnelRow(new Object[] {1L, "A", 100});
        row1UpdateBefore.setTableId(TablePath.DEFAULT.getFullName());
        row1UpdateBefore.setRowKind(RowKind.UPDATE_BEFORE);

        ReadonlyConfig testConfig = getTestConfigFile(conf);
        FakeConfig fakeConfig = FakeConfig.buildWithConfig(testConfig);
        FakeDataGenerator fakeDataGenerator = new FakeDataGenerator(fakeConfig, null);
        List<SeaTunnelRow> seaTunnelRows = new ArrayList<>();
        long generatedRows = fakeDataGenerator.generateCustomRows(2, 2, seaTunnelRows::add);

        Assertions.assertEquals(6, fakeDataGenerator.getCustomRowCount());
        Assertions.assertEquals(2, generatedRows);
        Assertions.assertIterableEquals(Arrays.asList(row3, row1UpdateBefore), seaTunnelRows);
    }

    @ParameterizedTest
    @ValueSource(strings = {"fake-vector.conf"})
    public void testVectorParse(String conf) throws FileNotFoundException, URISyntaxException {
        ReadonlyConfig testConfig = getTestConfigFile(conf);
        FakeConfig fakeConfig = FakeConfig.buildWithConfig(testConfig);
        FakeDataGenerator fakeDataGenerator = new FakeDataGenerator(fakeConfig, null);
        List<SeaTunnelRow> seaTunnelRows =
                fakeDataGenerator.generateFakedRows(fakeConfig.getRowNum());
        seaTunnelRows.forEach(
                seaTunnelRow ->
                        Assertions.assertEquals(
                                65,
                                seaTunnelRow.getBytesSize(
                                        new SeaTunnelRowType(
                                                new String[] {
                                                    "field1", "field2", "field3", "field4", "field5"
                                                },
                                                new SeaTunnelDataType<?>[] {
                                                    VectorType.VECTOR_FLOAT_TYPE,
                                                    VectorType.VECTOR_BINARY_TYPE,
                                                    VectorType.VECTOR_FLOAT16_TYPE,
                                                    VectorType.VECTOR_BFLOAT16_TYPE,
                                                    VectorType.VECTOR_SPARSE_FLOAT_TYPE
                                                }))));
        Assertions.assertNotNull(seaTunnelRows);
    }

    @ParameterizedTest
    @ValueSource(strings = {"fake-data.column.conf"})
    public void testColumnDataParse(String conf) throws FileNotFoundException, URISyntaxException {
        ReadonlyConfig testConfig = getTestConfigFile(conf);
        FakeConfig fakeConfig = FakeConfig.buildWithConfig(testConfig);
        FakeDataGenerator fakeDataGenerator = new FakeDataGenerator(fakeConfig, null);
        List<SeaTunnelRow> seaTunnelRows =
                fakeDataGenerator.generateFakedRows(fakeConfig.getRowNum());
        seaTunnelRows.forEach(
                seaTunnelRow -> {
                    Assertions.assertEquals(
                            seaTunnelRow.getField(0).toString(), "Andersen's Fairy Tales");
                    Assertions.assertEquals(seaTunnelRow.getField(1).toString().length(), 100);
                    Assertions.assertEquals(seaTunnelRow.getField(2).toString(), "10.1");
                    Assertions.assertNotNull(seaTunnelRow.getField(3).toString());
                    Assertions.assertNotNull(seaTunnelRow.getField(4).toString());
                    //  VectorType.VECTOR_FLOAT_TYPE
                    Assertions.assertEquals(
                            8, ((ByteBuffer) seaTunnelRow.getField(5)).capacity() / 4);
                    // VectorType.VECTOR_BINARY_TYPE
                    Assertions.assertEquals(
                            16, ((ByteBuffer) seaTunnelRow.getField(6)).capacity() * 8);
                    // VectorType.VECTOR_FLOAT16_TYPE
                    Assertions.assertEquals(
                            8, ((ByteBuffer) seaTunnelRow.getField(7)).capacity() / 2);
                    // VectorType.VECTOR_BFLOAT16_TYPE
                    Assertions.assertEquals(
                            8, ((ByteBuffer) seaTunnelRow.getField(8)).capacity() / 2);
                    // VectorType.VECTOR_SPARSE_FLOAT_TYPE
                    Assertions.assertEquals(8, ((Map) seaTunnelRow.getField(9)).size());
                    Assertions.assertNotNull(seaTunnelRow.getField(10).toString());
                    Assertions.assertNotNull(seaTunnelRow.getField(11).toString());
                    Assertions.assertEquals(
                            436,
                            seaTunnelRow.getBytesSize(
                                    new SeaTunnelRowType(
                                            new String[] {
                                                "field1", "field2", "field3", "field4", "field5",
                                                "field6", "field7", "field8", "field9", "field10",
                                                "field11", "field12", "field13", "field14",
                                                "field15", "field16"
                                            },
                                            new SeaTunnelDataType<?>[] {
                                                BasicType.STRING_TYPE,
                                                BasicType.STRING_TYPE,
                                                BasicType.FLOAT_TYPE,
                                                BasicType.FLOAT_TYPE,
                                                BasicType.DOUBLE_TYPE,
                                                VectorType.VECTOR_FLOAT_TYPE,
                                                VectorType.VECTOR_BINARY_TYPE,
                                                VectorType.VECTOR_FLOAT16_TYPE,
                                                VectorType.VECTOR_BFLOAT16_TYPE,
                                                VectorType.VECTOR_SPARSE_FLOAT_TYPE,
                                                LocalTimeType.LOCAL_DATE_TIME_TYPE,
                                                LocalTimeType.LOCAL_DATE_TIME_TYPE,
                                                LocalTimeType.LOCAL_TIME_TYPE,
                                                LocalTimeType.LOCAL_TIME_TYPE,
                                                LocalTimeType.LOCAL_DATE_TYPE,
                                                LocalTimeType.LOCAL_DATE_TYPE
                                            })));
                });
    }

    @ParameterizedTest
    @ValueSource(strings = {"fake-data.schema.default.conf"})
    public void testDataParse(String conf) throws FileNotFoundException, URISyntaxException {
        ReadonlyConfig testConfig = getTestConfigFile(conf);
        FakeConfig fakeConfig = FakeConfig.buildWithConfig(testConfig);
        FakeDataGenerator fakeDataGenerator = new FakeDataGenerator(fakeConfig, null);
        List<SeaTunnelRow> seaTunnelRows =
                fakeDataGenerator.generateFakedRows(fakeConfig.getRowNum());
        seaTunnelRows.forEach(
                seaTunnelRow -> {
                    Assertions.assertInstanceOf(Long.class, seaTunnelRow.getField(0));
                    Assertions.assertInstanceOf(String.class, seaTunnelRow.getField(1));
                    Assertions.assertInstanceOf(Integer.class, seaTunnelRow.getField(2));
                    Assertions.assertInstanceOf(LocalDateTime.class, seaTunnelRow.getField(3));
                    Assertions.assertInstanceOf(LocalTime.class, seaTunnelRow.getField(4));
                    Assertions.assertInstanceOf(LocalDate.class, seaTunnelRow.getField(5));
                });
    }

    @ParameterizedTest
    @ValueSource(strings = {"fake-auto-increment-id.conf", "fake-auto-increment-id.conf"})
    public void testAutoIncrementId(String conf) throws FileNotFoundException, URISyntaxException {
        ReadonlyConfig testConfig = getTestConfigFile(conf);
        int parallelism = testConfig.getOptional(EnvCommonOptions.PARALLELISM).orElse(1);
        FakeConfig fakeConfig = FakeConfig.buildWithConfig(testConfig);
        List<CompletableFuture<List<SeaTunnelRow>>> futures = new ArrayList<>();
        String jobId = UUID.randomUUID().toString();
        for (int i = 0; i < parallelism; i++) {
            CompletableFuture<List<SeaTunnelRow>> uCompletableFuture =
                    CompletableFuture.supplyAsync(
                            () -> {
                                FakeDataGenerator fakeDataGenerator =
                                        new FakeDataGenerator(fakeConfig, jobId);
                                return fakeDataGenerator.generateFakedRows(fakeConfig.getRowNum());
                            });
            futures.add(uCompletableFuture);
        }
        CompletableFuture.allOf(futures.toArray(new CompletableFuture[0]));
        List<SeaTunnelRow> seaTunnelRows =
                futures.stream()
                        .map(CompletableFuture::join)
                        .flatMap(List::stream)
                        .collect(Collectors.toList());
        List<Integer> ids =
                seaTunnelRows.stream()
                        .map(seaTunnelRow -> (int) seaTunnelRow.getField(0))
                        .distinct()
                        .sorted(Integer::compareTo)
                        .collect(Collectors.toList());
        Assertions.assertEquals(200, ids.size());
        ids.stream().min(Integer::compareTo).ifPresent(min -> Assertions.assertEquals(100, min));
        ids.stream().max(Integer::compareTo).ifPresent(max -> Assertions.assertEquals(299, max));
    }

    private ReadonlyConfig getTestConfigFile(String configFile)
            throws FileNotFoundException, URISyntaxException {
        if (!configFile.startsWith("/")) {
            configFile = "/" + configFile;
        }
        URL resource = FakeDataGeneratorTest.class.getResource(configFile);
        if (resource == null) {
            throw new FileNotFoundException("Can't find config file: " + configFile);
        }
        String path = Paths.get(resource.toURI()).toString();
        Config config = ConfigFactory.parseFile(new File(path));
        assert config.hasPath("FakeSource");
        return ReadonlyConfig.fromConfig(config.getConfig("FakeSource"));
    }
}
