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

import org.apache.seatunnel.api.table.type.BasicType;
import org.apache.seatunnel.api.table.type.DecimalType;
import org.apache.seatunnel.api.table.type.SeaTunnelDataType;
import org.apache.seatunnel.api.table.type.SeaTunnelRow;
import org.apache.seatunnel.api.table.type.SeaTunnelRowType;
import org.apache.seatunnel.common.utils.DateTimeUtils;
import org.apache.seatunnel.common.utils.DateUtils;
import org.apache.seatunnel.common.utils.TimeUtils;
import org.apache.seatunnel.connectors.seatunnel.file.sink.config.FileSinkConfig;
import org.apache.seatunnel.connectors.seatunnel.file.sink.util.ExcelGenerator;

import org.apache.poi.ss.usermodel.Cell;
import org.apache.poi.ss.usermodel.CellType;
import org.apache.poi.ss.usermodel.Row;
import org.apache.poi.xssf.usermodel.XSSFWorkbook;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import com.alibaba.excel.EasyExcel;
import com.alibaba.excel.context.AnalysisContext;
import com.alibaba.excel.event.AnalysisEventListener;
import lombok.extern.slf4j.Slf4j;

import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.File;
import java.io.FileOutputStream;
import java.io.IOException;
import java.math.BigDecimal;
import java.util.Arrays;
import java.util.List;
import java.util.Map;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertTrue;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

@Slf4j
public class ExcelGeneratorTest {

    private FileSinkConfig fileSinkConfig;
    private SeaTunnelRowType rowType;
    private List<Integer> sinkColumnsIndexInRow;

    @BeforeEach
    public void setUp() {
        fileSinkConfig = mock(FileSinkConfig.class);
        when(fileSinkConfig.getMaxRowsInMemory()).thenReturn(100);
        when(fileSinkConfig.getSheetName()).thenReturn("TestSheet");
        when(fileSinkConfig.getDateFormat()).thenReturn(DateUtils.Formatter.YYYY_MM_DD);
        when(fileSinkConfig.getDatetimeFormat())
                .thenReturn(DateTimeUtils.Formatter.YYYY_MM_DD_HH_MM_SS);
        when(fileSinkConfig.getTimeFormat()).thenReturn(TimeUtils.Formatter.HH_MM_SS);
        when(fileSinkConfig.getSheetMaxRows()).thenReturn(1048576);
        rowType =
                new SeaTunnelRowType(
                        new String[] {"id", "name", "age", "email"},
                        new org.apache.seatunnel.api.table.type.SeaTunnelDataType[] {
                            BasicType.INT_TYPE,
                            BasicType.STRING_TYPE,
                            BasicType.INT_TYPE,
                            BasicType.STRING_TYPE
                        });

        sinkColumnsIndexInRow = Arrays.asList(0, 1, 2, 3);
    }

    @Test
    public void testGenerateBasicExcelFile() throws IOException {
        File outputDir = new File("target/test-output");
        if (!outputDir.exists()) {
            outputDir.mkdirs();
        }

        File outputFile = new File(outputDir, "basic-test.xlsx");

        ExcelGenerator excelGenerator =
                new ExcelGenerator(sinkColumnsIndexInRow, rowType, fileSinkConfig);

        SeaTunnelRow[] testData = {
            new SeaTunnelRow(new Object[] {1, "Alice", 25, "alice@test.com"}),
            new SeaTunnelRow(new Object[] {2, "Bob", 30, "bob@test.com"}),
            new SeaTunnelRow(new Object[] {3, "Charlie", 35, "charlie@test.com"}),
            new SeaTunnelRow(new Object[] {4, "Diana", 28, "diana@test.com"}),
            new SeaTunnelRow(new Object[] {5, null, 22, null})
        };

        for (SeaTunnelRow row : testData) {
            excelGenerator.writeData(row);
        }

        try (FileOutputStream fos = new FileOutputStream(outputFile)) {
            excelGenerator.flushAndCloseExcel(fos);
        }

        assertTrue("File should exist", outputFile.exists());
        assertTrue("File should not be empty", outputFile.length() > 0);

        validateGeneratedFile(outputFile, 5, 0);
    }

    @Test
    public void testGenerateLargeDataFile() throws IOException {
        File outputDir = new File("target/test-output");
        if (!outputDir.exists()) {
            outputDir.mkdirs();
        }

        File outputFile = new File(outputDir, "large-test.xlsx");

        ExcelGenerator excelGenerator =
                new ExcelGenerator(sinkColumnsIndexInRow, rowType, fileSinkConfig);

        int totalRows = 1200000;

        for (int i = 1; i <= totalRows; i++) {
            SeaTunnelRow row =
                    new SeaTunnelRow(
                            new Object[] {
                                i, "User" + i, 20 + (i % 50), "user" + i + "@example.com"
                            });
            excelGenerator.writeData(row);
        }

        try (FileOutputStream fos = new FileOutputStream(outputFile)) {
            excelGenerator.flushAndCloseExcel(fos);
        }

        assertTrue("Large file should exist", outputFile.exists());
        validateGeneratedFile(outputFile, 1048575, 0);
        validateGeneratedFile(outputFile, totalRows - 1048575, 1);
    }

    private void validateGeneratedFile(File file, int expectedDataRows, int sheetNo)
            throws IOException {
        AtomicInteger rowCount = new AtomicInteger(0);
        AtomicBoolean headerValid = new AtomicBoolean(false);
        EasyExcel.read(file)
                .registerReadListener(
                        new AnalysisEventListener<Map<Integer, String>>() {
                            @Override
                            public void invoke(Map<Integer, String> data, AnalysisContext context) {
                                rowCount.incrementAndGet();
                                if (rowCount.get() % 50000 == 0) {
                                    log.info("Processed " + rowCount.get() + " rows");
                                }
                            }

                            @Override
                            public void invokeHeadMap(
                                    Map<Integer, String> headMap, AnalysisContext context) {
                                headerValid.set(
                                        "id".equals(headMap.get(0))
                                                && "name".equals(headMap.get(1))
                                                && "age".equals(headMap.get(2))
                                                && "email".equals(headMap.get(3)));
                            }

                            @Override
                            public void doAfterAllAnalysed(AnalysisContext context) {
                                log.info("Validation completed. Total rows: " + rowCount.get());
                            }
                        })
                .sheet(sheetNo)
                .doRead();

        assertTrue("Headers should be valid", headerValid.get());
        assertEquals("Should have correct number of rows", expectedDataRows, rowCount.get());
    }

    @Test
    public void testGenerateExcelFileWithReorderedColumns() throws IOException {
        File outputDir = new File("target/test-output");
        if (!outputDir.exists()) {
            outputDir.mkdirs();
        }

        File outputFile = new File(outputDir, "reordered-columns-test.xlsx");

        // Use non-consecutive indices to test the fix
        List<Integer> reorderedColumnsIndexInRow = Arrays.asList(3, 1, 2, 0);
        ExcelGenerator excelGenerator =
                new ExcelGenerator(reorderedColumnsIndexInRow, rowType, fileSinkConfig);

        SeaTunnelRow[] testData = {
            new SeaTunnelRow(new Object[] {1, "Alice", 25, "alice@test.com"}),
            new SeaTunnelRow(new Object[] {2, "Bob", 30, "bob@test.com"})
        };

        for (SeaTunnelRow row : testData) {
            excelGenerator.writeData(row);
        }

        try (FileOutputStream fos = new FileOutputStream(outputFile)) {
            excelGenerator.flushAndCloseExcel(fos);
        }

        assertTrue("File should exist", outputFile.exists());
        assertTrue("File should not be empty", outputFile.length() > 0);

        // Validate the reordered columns
        validateReorderedColumnsFile(outputFile, 2, 0);
    }

    private void validateReorderedColumnsFile(File file, int expectedDataRows, int sheetNo)
            throws IOException {
        AtomicInteger rowCount = new AtomicInteger(0);
        AtomicBoolean headerValid = new AtomicBoolean(false);
        EasyExcel.read(file)
                .registerReadListener(
                        new AnalysisEventListener<Map<Integer, String>>() {
                            @Override
                            public void invoke(Map<Integer, String> data, AnalysisContext context) {
                                rowCount.incrementAndGet();
                                // For reordered columns [3, 1, 2, 0], the values should be in this
                                // order

                                // Check that first column is email (index 3 in original row)
                                // Second column is name (index 1 in original row)
                                // Third column is age (index 2 in original row)
                                // Fourth column is id (index 0 in original row)
                                String email = data.get(0);
                                String name = data.get(1);
                                String age = data.get(2);
                                String id = data.get(3);
                                assertTrue(
                                        "Email should be valid",
                                        email != null && email.endsWith("@test.com"));
                                assertTrue(
                                        "Name should be valid",
                                        name != null
                                                && (name.equals("Alice") || name.equals("Bob")));
                                assertTrue(
                                        "Age should be valid",
                                        age != null && (age.equals("25") || age.equals("30")));
                                assertTrue(
                                        "Id should be valid",
                                        id != null && (id.equals("1") || id.equals("2")));
                            }

                            @Override
                            public void invokeHeadMap(
                                    Map<Integer, String> headMap, AnalysisContext context) {
                                // For reordered columns [3, 1, 2, 0], headers should be in this
                                // order
                                headerValid.set(
                                        "email".equals(headMap.get(0))
                                                && "name".equals(headMap.get(1))
                                                && "age".equals(headMap.get(2))
                                                && "id".equals(headMap.get(3)));
                            }

                            @Override
                            public void doAfterAllAnalysed(AnalysisContext context) {
                                log.info("Validation completed. Total rows: " + rowCount.get());
                            }
                        })
                .sheet(sheetNo)
                .doRead();

        assertTrue("Headers should be valid", headerValid.get());
        assertEquals("Should have correct number of rows", expectedDataRows, rowCount.get());
    }

    @Test
    public void testDecimalKeepsAllDigits() throws IOException {
        when(fileSinkConfig.getFieldDelimiter()).thenReturn(",");
        SeaTunnelRowType decimalRowType =
                new SeaTunnelRowType(
                        new String[] {"c_decimal"},
                        new SeaTunnelDataType[] {new DecimalType(20, 4)});
        ExcelGenerator excelGenerator =
                new ExcelGenerator(Arrays.asList(0), decimalRowType, fileSinkConfig);
        excelGenerator.writeData(new SeaTunnelRow(new Object[] {new BigDecimal("1012345.6699")}));
        // 17 significant digits: not representable as a double
        excelGenerator.writeData(
                new SeaTunnelRow(new Object[] {new BigDecimal("9215784885957046.9450")}));
        // 0.1 + 0.2: the shortest text of its double, so a number cell reads it back unchanged
        excelGenerator.writeData(
                new SeaTunnelRow(new Object[] {new BigDecimal("0.30000000000000004")}));
        // 16 real digits that a double holds: read back unchanged, so a number cell
        excelGenerator.writeData(
                new SeaTunnelRow(new Object[] {new BigDecimal("9.876543210987654")}));
        ByteArrayOutputStream output = new ByteArrayOutputStream();
        excelGenerator.flushAndCloseExcel(output);

        try (XSSFWorkbook workbook =
                new XSSFWorkbook(new ByteArrayInputStream(output.toByteArray()))) {
            Row exact = workbook.getSheetAt(0).getRow(1);
            assertEquals(CellType.NUMERIC, exact.getCell(0).getCellType());
            assertEquals(1012345.6699, exact.getCell(0).getNumericCellValue(), 0.0);

            Row wide = workbook.getSheetAt(0).getRow(2);
            assertEquals(CellType.STRING, wide.getCell(0).getCellType());
            assertEquals("9215784885957046.9450", wide.getCell(0).getStringCellValue());

            Row computed = workbook.getSheetAt(0).getRow(3);
            assertEquals(CellType.NUMERIC, computed.getCell(0).getCellType());
            assertEquals(0.1 + 0.2, computed.getCell(0).getNumericCellValue(), 0.0);

            Row sixteenDigits = workbook.getSheetAt(0).getRow(4);
            assertEquals(CellType.NUMERIC, sixteenDigits.getCell(0).getCellType());
            assertEquals(9.876543210987654, sixteenDigits.getCell(0).getNumericCellValue(), 0.0);
        }
    }

    @Test
    public void testDecimalWithLargeExponentIsWrittenAsScientificText() throws IOException {
        when(fileSinkConfig.getFieldDelimiter()).thenReturn(",");
        SeaTunnelRowType decimalRowType =
                new SeaTunnelRowType(
                        new String[] {"c_decimal"},
                        new SeaTunnelDataType[] {new DecimalType(20, 4)});
        ExcelGenerator excelGenerator =
                new ExcelGenerator(Arrays.asList(0), decimalRowType, fileSinkConfig);
        // The plain text would have 2^31 characters
        excelGenerator.writeData(new SeaTunnelRow(new Object[] {new BigDecimal("1E+2147483647")}));
        // A non-BigDecimal value in a DECIMAL column is converted through its text
        excelGenerator.writeData(new SeaTunnelRow(new Object[] {2.5d}));
        // Underflow to double zero must still preserve a nonzero decimal as compact text.
        excelGenerator.writeData(new SeaTunnelRow(new Object[] {new BigDecimal("1E-2147483647")}));
        excelGenerator.writeData(new SeaTunnelRow(new Object[] {new BigDecimal("-1E+2147483647")}));
        ByteArrayOutputStream output = new ByteArrayOutputStream();
        excelGenerator.flushAndCloseExcel(output);

        try (XSSFWorkbook workbook =
                new XSSFWorkbook(new ByteArrayInputStream(output.toByteArray()))) {
            Row large = workbook.getSheetAt(0).getRow(1);
            assertEquals(CellType.STRING, large.getCell(0).getCellType());
            assertEquals("1E+2147483647", large.getCell(0).getStringCellValue());

            Row converted = workbook.getSheetAt(0).getRow(2);
            assertEquals(CellType.NUMERIC, converted.getCell(0).getCellType());
            assertEquals(2.5, converted.getCell(0).getNumericCellValue(), 0.0);
            assertEquals(
                    "1E-2147483647",
                    workbook.getSheetAt(0).getRow(3).getCell(0).getStringCellValue());
            assertEquals(
                    "-1E+2147483647",
                    workbook.getSheetAt(0).getRow(4).getCell(0).getStringCellValue());
        }
    }

    /**
     * A decimal whose plain text has exactly the 32767 characters an Excel cell holds is written as
     * plain text; one character more and it is written as scientific text.
     */
    @Test
    public void testDecimalPlainTextLengthLimit() throws IOException {
        when(fileSinkConfig.getFieldDelimiter()).thenReturn(",");
        SeaTunnelRowType decimalRowType =
                new SeaTunnelRowType(
                        new String[] {"c_decimal"},
                        new SeaTunnelDataType[] {new DecimalType(38, 0)});
        ExcelGenerator excelGenerator =
                new ExcelGenerator(Arrays.asList(0), decimalRowType, fileSinkConfig);
        // A large exponent: a 1 followed by zeros
        BigDecimal largeAtLimit = BigDecimal.ONE.scaleByPowerOfTen(32766);
        BigDecimal largeOverLimit = BigDecimal.ONE.scaleByPowerOfTen(32767);
        // A small negative value: "-0." followed by zeros and a 1
        BigDecimal smallAtLimit = BigDecimal.ONE.negate().scaleByPowerOfTen(-32764);
        BigDecimal smallOverLimit = BigDecimal.ONE.negate().scaleByPowerOfTen(-32765);
        for (BigDecimal value :
                new BigDecimal[] {largeAtLimit, largeOverLimit, smallAtLimit, smallOverLimit}) {
            excelGenerator.writeData(new SeaTunnelRow(new Object[] {value}));
        }
        ByteArrayOutputStream output = new ByteArrayOutputStream();
        excelGenerator.flushAndCloseExcel(output);

        try (XSSFWorkbook workbook =
                new XSSFWorkbook(new ByteArrayInputStream(output.toByteArray()))) {
            Cell largePlain = workbook.getSheetAt(0).getRow(1).getCell(0);
            assertEquals(CellType.STRING, largePlain.getCellType());
            assertEquals(32767, largePlain.getStringCellValue().length());
            assertEquals(largeAtLimit.toPlainString(), largePlain.getStringCellValue());

            Cell largeScientific = workbook.getSheetAt(0).getRow(2).getCell(0);
            assertEquals(CellType.STRING, largeScientific.getCellType());
            assertEquals("1E+32767", largeScientific.getStringCellValue());

            Cell smallPlain = workbook.getSheetAt(0).getRow(3).getCell(0);
            assertEquals(CellType.STRING, smallPlain.getCellType());
            assertEquals(32767, smallPlain.getStringCellValue().length());
            assertEquals(smallAtLimit.toPlainString(), smallPlain.getStringCellValue());

            Cell smallScientific = workbook.getSheetAt(0).getRow(4).getCell(0);
            assertEquals(CellType.STRING, smallScientific.getCellType());
            assertEquals("-1E-32765", smallScientific.getStringCellValue());
        }
    }
}
