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

package org.apache.seatunnel.e2e.connector.file.local;

import org.apache.seatunnel.shade.com.google.common.collect.Lists;
import org.apache.seatunnel.shade.org.apache.commons.lang3.StringUtils;

import org.apache.seatunnel.api.table.catalog.TablePath;
import org.apache.seatunnel.connectors.seatunnel.file.config.FileSystemType;
import org.apache.seatunnel.connectors.seatunnel.file.hadoop.HadoopFileSystemProxy;
import org.apache.seatunnel.connectors.seatunnel.file.local.catalog.LocalFileCatalog;
import org.apache.seatunnel.connectors.seatunnel.file.local.config.LocalFileHadoopConf;
import org.apache.seatunnel.e2e.common.TestSuiteBase;
import org.apache.seatunnel.e2e.common.container.ContainerExtendedFactory;
import org.apache.seatunnel.e2e.common.container.EngineType;
import org.apache.seatunnel.e2e.common.container.TestContainer;
import org.apache.seatunnel.e2e.common.container.TestContainerId;
import org.apache.seatunnel.e2e.common.container.TestHelper;
import org.apache.seatunnel.e2e.common.junit.DisabledOnContainer;
import org.apache.seatunnel.e2e.common.junit.TestContainerExtension;
import org.apache.seatunnel.e2e.common.util.ContainerUtil;
import org.apache.seatunnel.e2e.common.util.JobIdGenerator;

import org.apache.commons.compress.archivers.tar.TarArchiveEntry;
import org.apache.commons.compress.archivers.tar.TarArchiveOutputStream;
import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.fs.RawLocalFileSystem;
import org.apache.orc.CompressionKind;
import org.apache.orc.OrcFile;
import org.apache.orc.Reader;
import org.apache.orc.TypeDescription;
import org.apache.orc.Writer;
import org.apache.orc.storage.ql.exec.vector.LongColumnVector;
import org.apache.orc.storage.ql.exec.vector.VectorizedRowBatch;
import org.apache.poi.ss.usermodel.Sheet;
import org.apache.poi.xssf.usermodel.XSSFWorkbook;

import org.awaitility.Awaitility;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.TestTemplate;
import org.junit.jupiter.api.io.TempDir;
import org.testcontainers.containers.Container;
import org.testcontainers.containers.GenericContainer;
import org.testcontainers.shaded.com.github.dockerjava.core.command.ExecStartResultCallback;
import org.testcontainers.utility.MountableFile;

import com.github.dockerjava.api.command.ExecCreateCmdResponse;
import io.airlift.compress.lzo.LzopCodec;
import lombok.SneakyThrows;
import lombok.extern.slf4j.Slf4j;

import java.io.ByteArrayOutputStream;
import java.io.File;
import java.io.FileInputStream;
import java.io.FileOutputStream;
import java.io.IOException;
import java.io.OutputStream;
import java.nio.charset.StandardCharsets;
import java.nio.file.FileVisitResult;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.nio.file.SimpleFileVisitor;
import java.nio.file.attribute.BasicFileAttributes;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Random;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.zip.GZIPOutputStream;
import java.util.zip.ZipEntry;
import java.util.zip.ZipOutputStream;

@DisabledOnContainer(
        value = {TestContainerId.SPARK_2_4},
        type = {},
        disabledReason = "The apache-compress version is not compatible with apache-poi")
@Slf4j
public class LocalFileIT extends TestSuiteBase {

    private GenericContainer<?> baseContainer;

    @TempDir private Path orcCompressionDirectory;

    /** Copy data files to container */
    @TestContainerExtension
    private final ContainerExtendedFactory extendedFactory =
            container -> {
                this.baseContainer = container;

                Path xlsGz =
                        convertToGzFile(
                                Lists.newArrayList(
                                        ContainerUtil.getResourcesFile("/excel/e2e.xls")),
                                "e2e-gz.xls");
                ContainerUtil.copyFileIntoContainers(
                        xlsGz, "/seatunnel/read/gz/excel/single/e2e-gz.xls.gz", container);

                Path xlsxGz =
                        convertToGzFile(
                                Lists.newArrayList(
                                        ContainerUtil.getResourcesFile("/excel/e2e.xlsx")),
                                "e2e-gz.xlsx");
                ContainerUtil.copyFileIntoContainers(
                        xlsxGz, "/seatunnel/read/gz/excel/single/e2e-gz.xlsx.gz", container);

                ContainerUtil.copyFileIntoContainers(
                        "/json/e2e.json",
                        "/seatunnel/read/json/name=tyrantlucifer/hobby=coding/e2e.json",
                        container);

                ContainerUtil.copyFileIntoContainers(
                        "/json/e2e_gbk.json",
                        "/seatunnel/read/encoding/json/e2e_gbk.json",
                        container);

                Path jsonLzo = convertToLzoFile(ContainerUtil.getResourcesFile("/json/e2e.json"));
                ContainerUtil.copyFileIntoContainers(
                        jsonLzo, "/seatunnel/read/lzo_json/e2e.json", container);

                ContainerUtil.copyFileIntoContainers(
                        "/text/e2e.txt",
                        "/seatunnel/read/text/name=tyrantlucifer/hobby=coding/e2e.txt",
                        container);

                Path txtZip =
                        convertToZipFile(
                                Lists.newArrayList(ContainerUtil.getResourcesFile("/text/e2e.txt")),
                                "e2e-txt");
                ContainerUtil.copyFileIntoContainers(
                        txtZip, "/seatunnel/read/zip/txt/single/e2e-txt.zip", container);

                Path multiTxtZip =
                        convertToZipFile(
                                Lists.newArrayList(
                                        ContainerUtil.getResourcesFile("/text/e2e.txt"),
                                        ContainerUtil.getResourcesFile("/text/e2e.txt")),
                                "multiZip");
                ContainerUtil.copyFileIntoContainers(
                        multiTxtZip, "/seatunnel/read/zip/txt/multifile/multiZip.zip", container);

                Path txtTar =
                        convertToTarFile(
                                Lists.newArrayList(ContainerUtil.getResourcesFile("/text/e2e.txt")),
                                "e2e-txt");
                ContainerUtil.copyFileIntoContainers(
                        txtTar, "/seatunnel/read/tar/txt/single/e2e-txt.tar", container);

                Path multiTxtTar =
                        convertToTarFile(
                                Lists.newArrayList(
                                        ContainerUtil.getResourcesFile("/text/e2e.txt"),
                                        ContainerUtil.getResourcesFile("/text/e2e.txt")),
                                "multiTar");
                ContainerUtil.copyFileIntoContainers(
                        multiTxtTar, "/seatunnel/read/tar/txt/multifile/multiTar.tar", container);

                Path txtTarGz =
                        convertToTarGzFile(
                                Lists.newArrayList(ContainerUtil.getResourcesFile("/text/e2e.txt")),
                                "e2e-txt");
                ContainerUtil.copyFileIntoContainers(
                        txtTarGz, "/seatunnel/read/tar_gz/txt/single/e2e-txt.tar.gz", container);

                Path multiTxtTarGz =
                        convertToTarGzFile(
                                Lists.newArrayList(
                                        ContainerUtil.getResourcesFile("/text/e2e.txt"),
                                        ContainerUtil.getResourcesFile("/text/e2e.txt")),
                                "multiTarGz");
                ContainerUtil.copyFileIntoContainers(
                        multiTxtTarGz,
                        "/seatunnel/read/tar_gz/txt/multifile/multiTarGz.tar.gz",
                        container);

                Path txtGz =
                        convertToGzFile(
                                Lists.newArrayList(ContainerUtil.getResourcesFile("/text/e2e.txt")),
                                "e2e-txt-gz");
                ContainerUtil.copyFileIntoContainers(
                        txtGz, "/seatunnel/read/gz/txt/single/e2e-txt-gz.gz", container);

                Path jsonZip =
                        convertToZipFile(
                                Lists.newArrayList(
                                        ContainerUtil.getResourcesFile("/json/e2e.json")),
                                "e2e-json");
                ContainerUtil.copyFileIntoContainers(
                        jsonZip, "/seatunnel/read/zip/json/single/e2e-json.zip", container);

                Path multiJsonZip =
                        convertToZipFile(
                                Lists.newArrayList(
                                        ContainerUtil.getResourcesFile("/json/e2e.json"),
                                        ContainerUtil.getResourcesFile("/json/e2e.json")),
                                "multiJson");
                ContainerUtil.copyFileIntoContainers(
                        multiJsonZip,
                        "/seatunnel/read/zip/json/multifile/multiJson.zip",
                        container);

                Path jsonGz =
                        convertToGzFile(
                                Lists.newArrayList(
                                        ContainerUtil.getResourcesFile("/json/e2e.json")),
                                "e2e-json-gz");
                ContainerUtil.copyFileIntoContainers(
                        jsonGz, "/seatunnel/read/gz/json/single/e2e-json-gz.gz", container);

                ContainerUtil.copyFileIntoContainers(
                        "/text/e2e_gbk.txt",
                        "/seatunnel/read/encoding/text/e2e_gbk.txt",
                        container);

                ContainerUtil.copyFileIntoContainers(
                        "/text/e2e_delimiter.txt",
                        "/seatunnel/read/text_delimiter/e2e.txt",
                        container);

                ContainerUtil.copyFileIntoContainers(
                        "/text/e2e_time_format.txt",
                        "/seatunnel/read/text_time_format/e2e.txt",
                        container);

                ContainerUtil.copyFileIntoContainers(
                        "/xml/e2e.xml", "/seatunnel/read/xml/e2e.xml", container);

                Path xmlZip =
                        convertToZipFile(
                                Lists.newArrayList(ContainerUtil.getResourcesFile("/xml/e2e.xml")),
                                "e2e-xml");
                ContainerUtil.copyFileIntoContainers(
                        xmlZip, "/seatunnel/read/zip/xml/single/e2e-xml.zip", container);

                Path xmlGz =
                        convertToGzFile(
                                Lists.newArrayList(ContainerUtil.getResourcesFile("/xml/e2e.xml")),
                                "e2e-xml-gz");
                ContainerUtil.copyFileIntoContainers(
                        xmlGz, "/seatunnel/read/gz/xml/single/e2e-xml-gz.gz", container);

                Path txtLzo = convertToLzoFile(ContainerUtil.getResourcesFile("/text/e2e.txt"));
                ContainerUtil.copyFileIntoContainers(
                        txtLzo, "/seatunnel/read/lzo_text/e2e.txt", container);
                ContainerUtil.copyFileIntoContainers(
                        "/excel/e2e.xlsx",
                        "/seatunnel/read/excel/name=tyrantlucifer/hobby=coding/e2e.xlsx",
                        container);
                ContainerUtil.copyFileIntoContainers(
                        "/excel/e2e.xls",
                        "/seatunnel/read/excel/name=tyrantlucifer/hobby=coding/e2e.xls",
                        container);

                Path headerProjectionFile =
                        Files.createTempFile("excel-header-projection-", ".xlsx");
                try {
                    createExcelHeaderProjectionFile(headerProjectionFile);
                    // Temporary files can be owner-only; allow the container process to read it.
                    container.copyFileToContainer(
                            MountableFile.forHostPath(headerProjectionFile, 0644),
                            "/seatunnel/read/excel_header_projection/e2e.xlsx");
                } finally {
                    Files.deleteIfExists(headerProjectionFile);
                }

                Path xlsxZip =
                        convertToZipFile(
                                Lists.newArrayList(
                                        ContainerUtil.getResourcesFile("/excel/e2e.xlsx")),
                                "e2e-txt");
                ContainerUtil.copyFileIntoContainers(
                        xlsxZip, "/seatunnel/read/zip/excel/single/e2e-xlsx.zip", container);

                Path multiXlsxZip =
                        convertToZipFile(
                                Lists.newArrayList(
                                        ContainerUtil.getResourcesFile("/excel/e2e.xlsx"),
                                        ContainerUtil.getResourcesFile("/excel/e2e.xlsx")),
                                "multiXlsxZip");
                ContainerUtil.copyFileIntoContainers(
                        multiXlsxZip,
                        "/seatunnel/read/zip/excel/multifile/multiZip.zip",
                        container);

                ContainerUtil.copyFileIntoContainers(
                        "/orc/e2e.orc",
                        "/seatunnel/read/orc/name=tyrantlucifer/hobby=coding/e2e.orc",
                        container);

                ContainerUtil.copyFileIntoContainers(
                        "/orc/orc_for_cast.orc", "/seatunnel/read/orc_cast/e2e.orc", container);

                ContainerUtil.copyFileIntoContainers(
                        "/parquet/e2e.parquet",
                        "/seatunnel/read/parquet/name=tyrantlucifer/hobby=coding/e2e.parquet",
                        container);

                ContainerUtil.copyFileIntoContainers(
                        "/binary/cat.png", "/seatunnel/read/binary/cat.png", container);

                ContainerUtil.copyFileIntoContainers(
                        "/excel/e2e.xlsx",
                        "/seatunnel/read/excel_filter/name=tyrantlucifer/hobby=coding/e2e_filter.xlsx",
                        container);

                ContainerUtil.copyFileIntoContainers(
                        "/excel/e2e.xlsx",
                        "/seatunnel/read/excel_filter_regex/name=tyrantlucifer/hobby=coding/e2e_filter.xlsx",
                        container);

                ContainerUtil.copyFileIntoContainers(
                        "/excel/special_excel.xlsx",
                        "/seatunnel/read/special_excel/special_excel.xlsx",
                        container);

                ContainerUtil.copyFileIntoContainers(
                        "/csv/break_line.csv",
                        "/seatunnel/read/csv/break_line/break_line.csv",
                        container);
                ContainerUtil.copyFileIntoContainers(
                        "/csv/csv_with_header1.csv",
                        "/seatunnel/read/csv/header/csv_with_header1.csv",
                        container);
                ContainerUtil.copyFileIntoContainers(
                        "/csv/csv_with_header2.csv",
                        "/seatunnel/read/csv/header/csv_with_header2.csv",
                        container);
                ContainerUtil.copyFileIntoContainers(
                        "/csv/default-values.csv",
                        "/seatunnel/read/csv/defaults/default-values.csv",
                        container);

                Path csvWithPreamble = Files.createTempFile("csv-preamble-", ".csv");
                try {
                    Files.write(
                            csvWithPreamble,
                            ("\uFEFF\"unclosed quote in report preamble\n"
                                            + "export generated today\n"
                                            + "name,id,age\n"
                                            + "\"Alice\nSmith\",1,10\n"
                                            + "Bob,2,20\n")
                                    .getBytes(StandardCharsets.UTF_8));
                    container.copyFileToContainer(
                            MountableFile.forHostPath(csvWithPreamble, 0644),
                            "/seatunnel/read/csv/preamble/data.csv");
                } finally {
                    Files.deleteIfExists(csvWithPreamble);
                }

                ContainerUtil.copyFileIntoContainers(
                        "/text/e2e_null_format.txt",
                        "/seatunnel/read/e2e_null_format/e2e_null_format.txt",
                        container);

                container.execInContainer(
                        "sh",
                        "-c",
                        "mkdir -p /seatunnel/read/markdown && printf '# E2E Markdown RAG\\n## Child\\nBody\\n' > /seatunnel/read/markdown/e2e.md");

                ContainerUtil.copyFileIntoContainers(
                        "/text/e2e.txt", "/seatunnel/read/recursive/e2e.txt", container);

                ContainerUtil.copyFileIntoContainers(
                        "/text/e2e.txt", "/seatunnel/read/recursive/subdir/e2e.txt", container);

                ContainerUtil.copyFileIntoContainers(
                        "/text/e2e.txt",
                        "/seatunnel/read/recursive/subdir/deeper/e2e.txt",
                        container);

                ContainerUtil.copyFileIntoContainers(
                        "/text/e2e.txt",
                        "/seatunnel/read/recursive/subdir/deeper/final/e2e.txt",
                        container);

                Container.ExecResult create =
                        container.execInContainer(
                                "mkdir", "-p", "/tmp/fake_empty", "/seatunnel/read/binary2");
                Assertions.assertEquals(0, create.getExitCode(), create.getStderr());
                // Fixture setup runs as root; engine workers may run as a different user.
                Container.ExecResult permissions =
                        container.execInContainer(
                                "chmod", "1777", "/tmp/fake_empty", "/seatunnel/read/binary2");
                Assertions.assertEquals(0, permissions.getExitCode(), permissions.getStderr());
                copyOrcStripeFixture(container);
            };

    @TestTemplate
    public void testLocalFileCsv(TestContainer container) throws IOException, InterruptedException {
        TestHelper helper = new TestHelper(container);
        helper.execute("/csv/fake_to_local_csv.conf");
        helper.execute("/csv/local_csv_to_assert.conf");
        helper.execute("/csv/local_csv_enable_split_to_assert.conf");
        helper.execute("/csv/fake_to_local_csv_nested_delimiter.conf");
        // On Flink the file is written in the TaskManager container, but files are listed in the
        // JobManager container.
        if (!container.identifier().getEngineType().equals(EngineType.FLINK)) {
            helper.execute("/csv/local_csv_nested_delimiter_to_assert.conf");
        }
        helper.execute("/csv/csv_with_header_to_assert.conf");
        helper.execute("/csv/default_values_to_assert.conf");
        helper.execute("/csv/breakline_csv_to_assert.conf");
    }

    @TestTemplate
    public void testLocalFileCsvWithPreamble(TestContainer container)
            throws IOException, InterruptedException {
        TestHelper helper = new TestHelper(container);
        helper.execute("/csv/csv_with_preamble_to_assert.conf");
        helper.execute("/csv/csv_with_header_to_assert.conf");
    }

    @TestTemplate
    public void testLocalFileExcel(TestContainer container)
            throws IOException, InterruptedException {
        TestHelper helper = new TestHelper(container);
        helper.execute("/excel/fake_to_local_excel.conf");
        helper.execute("/excel/local_excel_to_assert.conf");
        helper.execute("/excel/local_excel_projection_to_assert.conf");
        helper.execute("/excel/local_excel_header_projection_poi_to_assert.conf");
        helper.execute("/excel/local_excel_header_projection_easyexcel_to_assert.conf");
        helper.execute("/excel/special_excel_to_assert.conf");
        helper.execute("/excel/local_filter_excel_to_assert.conf");
        helper.execute("/excel/local_filter_regex_excel_to_assert.conf");
    }

    @TestTemplate
    public void testLocalFileText(TestContainer container)
            throws IOException, InterruptedException {
        TestHelper helper = new TestHelper(container);
        helper.execute("/text/fake_to_local_file_text.conf");
        helper.execute("/text/local_file_text_lzo_to_assert.conf");
        helper.execute("/text/local_file_delimiter_assert.conf");
        helper.execute("/text/local_file_time_format_assert.conf");
        helper.execute("/text/local_file_text_skip_headers.conf");
        helper.execute("/text/local_file_text_to_assert.conf");
        helper.execute("/text/local_file_text_projection_to_assert.conf");
        helper.execute("/text/fake_to_local_file_with_encoding.conf");
        helper.execute("/text/local_file_text_to_console_with_encoding.conf");
        helper.execute("/text/local_file_null_format_assert.conf");
    }

    @TestTemplate
    public void testLocalFileNullPartitionValue(TestContainer container)
            throws IOException, InterruptedException {
        TestHelper helper = new TestHelper(container);
        // A NULL partition value used to fail the job with a NullPointerException. The job must
        // now finish and write the partition directory with the literal text "null".
        helper.execute("/text/fake_to_local_file_null_partition.conf");
        Container.ExecResult execResult =
                baseContainer.execInContainer(
                        "sh", "-c", "ls -d /tmp/seatunnel/text_null_partition/c_null=null");
        Assertions.assertEquals(0, execResult.getExitCode(), execResult.getStderr());
    }

    @TestTemplate
    public void testLocalFileJson(TestContainer container)
            throws IOException, InterruptedException {
        TestHelper helper = new TestHelper(container);
        helper.execute("/json/fake_to_local_file_json.conf");
        helper.execute("/json/local_file_json_to_assert.conf");
        helper.execute("/json/local_file_json_enable_split_to_assert.conf");
        helper.execute("/json/local_file_json_lzo_to_console.conf");
        helper.execute("/json/fake_to_local_file_json_with_encoding.conf");
        helper.execute("/json/local_file_json_to_console_with_encoding.conf");
        helper.execute("/json/local_file_to_console.conf");
    }

    /** Exercises multiple real ORC stripes through the shared factory and parallel source. */
    @TestTemplate
    public void testLocalFileOrcStripeSplits(TestContainer container) throws Exception {
        // Spark closes task-local Assert writers before subsequent tasks have contributed rows.
        // Keep exact whole-file counting there; Flink and Zeta exercise parallel stripe readers.
        int parallelism = container.identifier().getEngineType() == EngineType.SPARK ? 1 : 2;
        Container.ExecResult result =
                container.executeJob(
                        "/orc/local_file_orc_stripes_to_assert.conf",
                        Lists.newArrayList("stripe_parallelism=" + parallelism));
        Assertions.assertEquals(0, result.getExitCode(), result.getStderr());
    }

    /** Prepare the fixture for each engine container, including distributed workers. */
    private void copyOrcStripeFixture(GenericContainer<?> container) throws IOException {
        Path directory = Files.createTempDirectory("seatunnel-orc-stripes-");
        Path file = directory.resolve("stripes.orc");
        org.apache.hadoop.fs.Path hadoopPath = new org.apache.hadoop.fs.Path(file.toUri());
        Configuration conf = new Configuration();
        TypeDescription schema = TypeDescription.fromString("struct<id:bigint,value:bigint>");
        try {
            try (Writer writer =
                    OrcFile.createWriter(
                            hadoopPath, OrcFile.writerOptions(conf).setSchema(schema))) {
                for (int stripe = 0; stripe < 6; stripe++) {
                    VectorizedRowBatch batch = schema.createRowBatch(128);
                    batch.size = 128;
                    for (int row = 0; row < batch.size; row++) {
                        ((LongColumnVector) batch.cols[0]).vector[row] = stripe * 128 + row;
                        ((LongColumnVector) batch.cols[1]).vector[row] = row;
                    }
                    writer.addRowBatch(batch);
                    writer.writeIntermediateFooter();
                }
            }
            try (Reader reader = OrcFile.createReader(hadoopPath, OrcFile.readerOptions(conf))) {
                Assertions.assertEquals(6, reader.getStripes().size());
            }
            ContainerUtil.copyFileIntoContainers(
                    file, "/seatunnel/read/orc-stripes/stripes.orc", container);
        } finally {
            Files.deleteIfExists(file);
            Files.deleteIfExists(directory.resolve(".stripes.orc.crc"));
            Files.deleteIfExists(directory);
        }
    }

    @TestTemplate
    public void testLocalFileParquetProjection(TestContainer container)
            throws IOException, InterruptedException {
        TestHelper helper = new TestHelper(container);
        helper.execute("/parquet/local_file_parquet_projection_to_assert.conf");
    }

    @TestTemplate
    public void testLocalFileOrcParquetBinaryXml(TestContainer container)
            throws IOException, InterruptedException {
        TestHelper helper = new TestHelper(container);
        helper.execute("/orc/fake_to_local_file_orc.conf");
        helper.execute("/orc/local_file_orc_to_assert.conf");
        helper.execute("/orc/local_file_orc_projection_to_assert.conf");
        helper.execute("/orc/local_file_orc_to_assert_with_time_and_cast.conf");
        helper.execute("/parquet/fake_to_local_file_parquet.conf");
        helper.execute("/parquet/local_file_parquet_to_assert.conf");
        helper.execute("/parquet/local_file_parquet_enable_split_to_assert.conf");
        helper.execute("/parquet/local_file_parquet_projection_to_assert.conf");
        helper.execute("/parquet/local_file_to_console.conf");
        helper.execute("/binary/local_file_binary_to_local_file_binary.conf");
        AtomicBoolean binaryCopied = new AtomicBoolean();
        container.executeExtraCommands(
                engine -> {
                    Container.ExecResult comparison =
                            engine.execInContainer(
                                    "sh",
                                    "-c",
                                    "if test -f /seatunnel/read/binary2/cat.png; then "
                                            + "cmp /seatunnel/read/binary/cat.png "
                                            + "/seatunnel/read/binary2/cat.png && printf matched; fi");
                    Assertions.assertEquals(0, comparison.getExitCode(), comparison.getStderr());
                    if ("matched".equals(comparison.getStdout().trim())) {
                        binaryCopied.set(true);
                    }
                });
        Assertions.assertTrue(binaryCopied.get(), "Missing committed binary copy");
        if (!container.identifier().getEngineType().equals(EngineType.FLINK)) {
            helper.execute("/binary/local_file_binary_to_assert.conf");
        }
        helper.execute("/xml/local_file_xml_to_assert.conf");
    }

    @TestTemplate
    @DisabledOnContainer(
            value = {},
            type = {EngineType.FLINK, EngineType.SPARK},
            disabledReason =
                    "LocalFile output must be available in the same container for footer inspection and readback.")
    public void testLocalFileOrcCompression(TestContainer container)
            throws IOException, InterruptedException {
        Configuration configuration = new Configuration();
        configuration.set("fs.file.impl", RawLocalFileSystem.class.getName());
        for (String codec : new String[] {"ZSTD", "SNAPPY", "NONE", "ZLIB", "LZ4"}) {
            List<String> variables = Arrays.asList("orc_codec=" + codec);
            Container.ExecResult write =
                    container.executeJob("/orc/local_file_orc_compression.conf", variables);
            Assertions.assertEquals(0, write.getExitCode(), write.getStderr());

            Container.ExecResult files =
                    baseContainer.execInContainer(
                            "find",
                            "/tmp/seatunnel/orc-compression/" + codec,
                            "-type",
                            "f",
                            "-name",
                            "*.orc");
            Assertions.assertEquals(0, files.getExitCode(), files.getStderr());
            Assertions.assertFalse(
                    files.getStdout().trim().isEmpty(), "No ORC output for " + codec);
            long rows = 0;
            int fileIndex = 0;
            for (String file : files.getStdout().trim().split("\\R")) {
                Path localFile =
                        orcCompressionDirectory.resolve(codec + "-" + fileIndex++ + ".orc");
                baseContainer.copyFileFromContainer(file, localFile.toString());
                try (Reader reader =
                        OrcFile.createReader(
                                new org.apache.hadoop.fs.Path(localFile.toUri()),
                                OrcFile.readerOptions(configuration))) {
                    Assertions.assertEquals(
                            CompressionKind.valueOf(codec), reader.getCompressionKind());
                    rows += reader.getNumberOfRows();
                }
            }
            Assertions.assertEquals(5L, rows, "Unexpected ORC row count for " + codec);

            Container.ExecResult read =
                    container.executeJob(
                            "/orc/local_file_orc_compression_to_assert.conf", variables);
            Assertions.assertEquals(0, read.getExitCode(), read.getStderr());
        }
    }

    @TestTemplate
    public void testLocalFileCompressed(TestContainer container)
            throws IOException, InterruptedException {
        TestHelper helper = new TestHelper(container);
        helper.execute("/text/local_file_zip_text_to_assert.conf");
        helper.execute("/text/local_file_gz_text_to_assert.conf");
        helper.execute("/text/local_file_multi_zip_text_to_assert.conf");
        helper.execute("/text/local_file_tar_text_to_assert.conf");
        helper.execute("/text/local_file_text_enable_split_to_assert.conf");
        helper.execute("/text/local_file_multi_tar_text_to_assert.conf");
        helper.execute("/text/local_file_tar_gz_text_to_assert.conf");
        helper.execute("/text/local_file_multi_tar_gz_text_to_assert.conf");
        helper.execute("/json/local_file_json_zip_to_assert.conf");
        helper.execute("/json/local_file_json_gz_to_assert.conf");
        helper.execute("/json/local_file_json_multi_zip_to_assert.conf");
        helper.execute("/xml/local_file_zip_xml_to_assert.conf");
        helper.execute("/xml/local_file_gz_xml_to_assert.conf");
        helper.execute("/excel/local_excel_zip_to_assert.conf");
        helper.execute("/excel/local_excel_multi_zip_to_assert.conf");
        helper.execute("/excel/local_excel_xls_gz_to_assert.conf");
        helper.execute("/excel/local_excel_xlsx_gz_to_assert.conf");

        // test read recursive file path
        helper.execute("/text/local_file_text_recursive_to_assert.conf");
        helper.execute("/text/local_file_text_non_recursive_to_assert.conf");
    }

    @TestTemplate
    public void testLocalFileReadMarkdownRagMetadata(TestContainer container)
            throws IOException, InterruptedException {
        TestHelper helper = new TestHelper(container);
        helper.execute("/markdown/local_file_markdown_rag_metadata_to_assert.conf");
    }

    @TestTemplate
    @DisabledOnContainer(
            value = {},
            type = {EngineType.FLINK, EngineType.SPARK},
            disabledReason =
                    "sync_mode=update needs to compare source/target on the same filesystem. Local filesystem is not shared between engine master/workers in Flink/Spark E2E.")
    public void testLocalFileBinaryUpdateModeDistcp(TestContainer container)
            throws IOException, InterruptedException {
        resetUpdateTestPath();
        putLocalFile("/tmp/seatunnel/update/src/test.bin", "abc");

        TestHelper helper = new TestHelper(container);
        helper.execute("/binary/local_file_binary_update_distcp.conf");
        Assertions.assertEquals("abc", readLocalFile("/tmp/seatunnel/update/dst/test.bin"));

        // Make target newer with same length, distcp strategy should SKIP overwrite.
        putLocalFile("/tmp/seatunnel/update/dst/test.bin", "zzz");
        helper.execute("/binary/local_file_binary_update_distcp.conf");
        Assertions.assertEquals("zzz", readLocalFile("/tmp/seatunnel/update/dst/test.bin"));

        // Change source length, distcp strategy should COPY overwrite.
        putLocalFile("/tmp/seatunnel/update/src/test.bin", "abcd");
        helper.execute("/binary/local_file_binary_update_distcp.conf");
        Assertions.assertEquals("abcd", readLocalFile("/tmp/seatunnel/update/dst/test.bin"));

        baseContainer.execInContainer("sh", "-c", "rm -rf /tmp/seatunnel/update");
    }

    @TestTemplate
    @DisabledOnContainer(
            value = {},
            type = {EngineType.FLINK, EngineType.SPARK},
            disabledReason =
                    "sync_mode=update needs to compare source/target on the same filesystem. Local filesystem is not shared between engine master/workers in Flink/Spark E2E.")
    public void testLocalFileBinaryUpdateModeStrictChecksum(TestContainer container)
            throws IOException, InterruptedException {
        resetUpdateTestPath();
        putLocalFile("/tmp/seatunnel/update/src/test.bin", "abc");

        TestHelper helper = new TestHelper(container);
        helper.execute("/binary/local_file_binary_update_strict_checksum.conf");
        Assertions.assertEquals("abc", readLocalFile("/tmp/seatunnel/update/dst/test.bin"));

        long firstMtimeSeconds = getLocalFileMtimeSeconds("/tmp/seatunnel/update/dst/test.bin");
        Thread.sleep(1100);

        helper.execute("/binary/local_file_binary_update_strict_checksum.conf");
        long secondMtimeSeconds = getLocalFileMtimeSeconds("/tmp/seatunnel/update/dst/test.bin");
        Assertions.assertEquals(
                firstMtimeSeconds,
                secondMtimeSeconds,
                "Strict checksum should skip unchanged files and keep target mtime");

        baseContainer.execInContainer("sh", "-c", "rm -rf /tmp/seatunnel/update");
    }

    @TestTemplate
    @DisabledOnContainer(
            value = {},
            type = {EngineType.FLINK, EngineType.SPARK},
            disabledReason =
                    "Continuous discovery is a long-running job. Local filesystem is not shared between engine master/workers in Flink/Spark E2E.")
    public void testLocalFileBinaryUpdateModeContinuousDiscovery(TestContainer container)
            throws IOException, InterruptedException {
        resetContinuousTestPath();
        putLocalFile("/tmp/seatunnel/continuous/src/test1.bin", "abc");

        String jobId = String.valueOf(JobIdGenerator.newJobId());
        CompletableFuture<Container.ExecResult> jobFuture =
                CompletableFuture.supplyAsync(
                        () -> {
                            try {
                                return container.executeJob(
                                        "/binary/local_file_binary_update_distcp_continuous.conf",
                                        jobId);
                            } catch (Exception e) {
                                throw new RuntimeException(e);
                            }
                        });

        Awaitility.await()
                .atMost(60, TimeUnit.SECONDS)
                .untilAsserted(
                        () ->
                                Assertions.assertEquals(
                                        "abc",
                                        readLocalFile("/tmp/seatunnel/continuous/dst/test1.bin")));

        long firstMtimeSeconds =
                getLocalFileMtimeSeconds("/tmp/seatunnel/continuous/dst/test1.bin");
        Thread.sleep(2500);
        long secondMtimeSeconds =
                getLocalFileMtimeSeconds("/tmp/seatunnel/continuous/dst/test1.bin");
        Assertions.assertEquals(
                firstMtimeSeconds,
                secondMtimeSeconds,
                "Continuous discovery should skip unchanged files in update mode.");

        putLocalFile("/tmp/seatunnel/continuous/src/test2.bin", "def");
        Awaitility.await()
                .atMost(60, TimeUnit.SECONDS)
                .untilAsserted(
                        () ->
                                Assertions.assertEquals(
                                        "def",
                                        readLocalFile("/tmp/seatunnel/continuous/dst/test2.bin")));

        Container.ExecResult cancelResult = container.cancelJob(jobId);
        Assertions.assertEquals(0, cancelResult.getExitCode(), cancelResult.getStderr());

        Container.ExecResult execResult;
        try {
            execResult = jobFuture.get(120, TimeUnit.SECONDS);
        } catch (Exception e) {
            throw new RuntimeException("Wait continuous job exit failed.", e);
        }
        Assertions.assertEquals(0, execResult.getExitCode(), execResult.getStderr());

        baseContainer.execInContainer("sh", "-c", "rm -rf /tmp/seatunnel/continuous");
    }

    @TestTemplate
    @DisabledOnContainer(
            value = {},
            type = {EngineType.FLINK, EngineType.SPARK},
            disabledReason =
                    "Continuous discovery is a long-running job. Local filesystem is not shared between engine master/workers in Flink/Spark E2E.")
    public void testLocalFileBinaryUpdateModeContinuousDiscoveryWithNonRecursiveScan(
            TestContainer container) throws IOException, InterruptedException {
        resetContinuousTestPath();

        String jobId = String.valueOf(JobIdGenerator.newJobId());
        CompletableFuture<Container.ExecResult> jobFuture =
                CompletableFuture.supplyAsync(
                        () -> {
                            try {
                                return container.executeJob(
                                        "/binary/local_file_binary_update_distcp_continuous_non_recursive.conf",
                                        jobId);
                            } catch (Exception e) {
                                throw new RuntimeException(e);
                            }
                        });

        putLocalFile("/tmp/seatunnel/continuous/src/root.bin", "root");
        putLocalFile("/tmp/seatunnel/continuous/src/subdir/nested.bin", "nested");

        Awaitility.await()
                .atMost(60, TimeUnit.SECONDS)
                .untilAsserted(
                        () ->
                                Assertions.assertEquals(
                                        "root",
                                        readLocalFile("/tmp/seatunnel/continuous/dst/root.bin")));

        Thread.sleep(3000);
        Assertions.assertFalse(
                isLocalFileExists("/tmp/seatunnel/continuous/dst/subdir/nested.bin"));

        cancelContinuousJob(container, jobId, jobFuture);
        baseContainer.execInContainer("sh", "-c", "rm -rf /tmp/seatunnel/continuous");
    }

    @TestTemplate
    @DisabledOnContainer(
            value = {},
            type = {EngineType.FLINK, EngineType.SPARK},
            disabledReason =
                    "Continuous discovery is a long-running job. Local filesystem is not shared between engine master/workers in Flink/Spark E2E.")
    public void testLocalFileBinaryUpdateModeContinuousDiscoveryPostSyncBackup(
            TestContainer container) throws IOException, InterruptedException {
        resetContinuousTestPath();
        putLocalFile("/tmp/seatunnel/continuous/src/backup-test.bin", "abc");

        String jobId = String.valueOf(JobIdGenerator.newJobId());
        CompletableFuture<Container.ExecResult> jobFuture =
                CompletableFuture.supplyAsync(
                        () -> {
                            try {
                                return container.executeJob(
                                        "/binary/local_file_binary_update_distcp_continuous_post_sync_backup.conf",
                                        jobId);
                            } catch (Exception e) {
                                throw new RuntimeException(e);
                            }
                        });

        Awaitility.await()
                .atMost(60, TimeUnit.SECONDS)
                .untilAsserted(
                        () ->
                                Assertions.assertEquals(
                                        "abc",
                                        readLocalFile(
                                                "/tmp/seatunnel/continuous/dst/backup-test.bin")));

        Awaitility.await()
                .atMost(60, TimeUnit.SECONDS)
                .untilAsserted(
                        () ->
                                Assertions.assertFalse(
                                        localFileExists(
                                                "/tmp/seatunnel/continuous/src/backup-test.bin"),
                                        "source file should be moved from source path after backup commit"));

        Awaitility.await()
                .atMost(60, TimeUnit.SECONDS)
                .untilAsserted(
                        () ->
                                Assertions.assertTrue(
                                        countLocalFiles(
                                                        "/tmp/seatunnel/continuous/backup",
                                                        "backup-test.bin.v*")
                                                > 0,
                                        "backup target should contain version-suffixed file"));

        cancelContinuousJob(container, jobId, jobFuture);
        baseContainer.execInContainer("sh", "-c", "rm -rf /tmp/seatunnel/continuous");
    }

    @TestTemplate
    @DisabledOnContainer(
            value = {},
            type = {EngineType.FLINK, EngineType.SPARK},
            disabledReason =
                    "Continuous discovery is a long-running job. Local filesystem is not shared between engine master/workers in Flink/Spark E2E.")
    public void testLocalFileContinuousBackupRetentionCleanup(TestContainer container)
            throws IOException, InterruptedException {
        resetContinuousTestPath();
        putLocalFile("/tmp/seatunnel/continuous/backup/retention-old.bin.v3_123456", "abc");

        String jobId = String.valueOf(JobIdGenerator.newJobId());
        CompletableFuture<Container.ExecResult> jobFuture =
                CompletableFuture.supplyAsync(
                        () -> {
                            try {
                                return container.executeJob(
                                        "/binary/local_file_binary_update_distcp_continuous_post_sync_backup_retention.conf",
                                        jobId);
                            } catch (Exception e) {
                                throw new RuntimeException(e);
                            }
                        });

        Awaitility.await()
                .atMost(90, TimeUnit.SECONDS)
                .untilAsserted(
                        () ->
                                Assertions.assertEquals(
                                        0L,
                                        countLocalFiles(
                                                "/tmp/seatunnel/continuous/backup", "*.bin.v*"),
                                        "retention should remove expired backup files"));

        cancelContinuousJob(container, jobId, jobFuture);
        baseContainer.execInContainer("sh", "-c", "rm -rf /tmp/seatunnel/continuous");
    }

    @TestTemplate
    @DisabledOnContainer(
            value = {},
            type = {EngineType.FLINK, EngineType.SPARK},
            disabledReason =
                    "Continuous discovery is a long-running job. Local filesystem is not shared between engine master/workers in Flink/Spark E2E.")
    public void testLocalFileBinaryUpdateModeContinuousDiscoveryPostSyncDelete(
            TestContainer container) throws IOException, InterruptedException {
        resetContinuousTestPath();
        putLocalFile("/tmp/seatunnel/continuous/src/delete-test.bin", "abc");

        String jobId = String.valueOf(JobIdGenerator.newJobId());
        CompletableFuture<Container.ExecResult> jobFuture =
                CompletableFuture.supplyAsync(
                        () -> {
                            try {
                                return container.executeJob(
                                        "/binary/local_file_binary_update_distcp_continuous_post_sync_delete.conf",
                                        jobId);
                            } catch (Exception e) {
                                throw new RuntimeException(e);
                            }
                        });

        Awaitility.await()
                .atMost(60, TimeUnit.SECONDS)
                .untilAsserted(
                        () ->
                                Assertions.assertEquals(
                                        "abc",
                                        readLocalFile(
                                                "/tmp/seatunnel/continuous/dst/delete-test.bin")));

        Awaitility.await()
                .atMost(60, TimeUnit.SECONDS)
                .untilAsserted(
                        () ->
                                Assertions.assertFalse(
                                        localFileExists(
                                                "/tmp/seatunnel/continuous/src/delete-test.bin"),
                                        "source file should be deleted after checkpoint-gated post-sync commit"));

        cancelContinuousJob(container, jobId, jobFuture);
        baseContainer.execInContainer("sh", "-c", "rm -rf /tmp/seatunnel/continuous");
    }

    @TestTemplate
    @DisabledOnContainer(
            value = {},
            type = {EngineType.FLINK, EngineType.SPARK},
            disabledReason =
                    "sync_mode=update needs to compare source/target on the same filesystem. Local filesystem is not shared between engine master/workers in Flink/Spark E2E.")
    public void testLocalFileBinaryUpdateModeDistcpWithNonRecursiveScan(TestContainer container)
            throws IOException, InterruptedException {
        resetUpdateTestPath();
        putLocalFile("/tmp/seatunnel/update/src/root.bin", "root-updated-v2");
        putLocalFile("/tmp/seatunnel/update/src/subdir/nested.bin", "nest-updated-v2");
        putLocalFile("/tmp/seatunnel/update/dst/root.bin", "root-stale-v1");
        putLocalFile("/tmp/seatunnel/update/dst/subdir/nested.bin", "nest-stale-v1");

        TestHelper helper = new TestHelper(container);
        helper.execute("/binary/local_file_binary_update_non_recursive_distcp.conf");

        Assertions.assertEquals(
                "root-updated-v2", readLocalFile("/tmp/seatunnel/update/dst/root.bin"));
        Assertions.assertEquals(
                "nest-stale-v1", readLocalFile("/tmp/seatunnel/update/dst/subdir/nested.bin"));

        baseContainer.execInContainer("sh", "-c", "rm -rf /tmp/seatunnel/update");
    }

    @TestTemplate
    @DisabledOnContainer(
            value = {},
            type = {EngineType.FLINK, EngineType.SPARK},
            disabledReason =
                    "sync_mode=update needs to compare source/target on the same filesystem. Local filesystem is not shared between engine master/workers in Flink/Spark E2E.")
    public void testLocalFileBinaryUpdateModeStrictChecksumSkipsNestedChangesWithNonRecursiveScan(
            TestContainer container) throws IOException, InterruptedException {
        resetUpdateTestPath();
        putLocalFile("/tmp/seatunnel/update/src/root.bin", "root-same-v1");
        putLocalFile("/tmp/seatunnel/update/src/subdir/nested.bin", "nest-new-v1");
        putLocalFile("/tmp/seatunnel/update/dst/root.bin", "root-same-v1");
        putLocalFile("/tmp/seatunnel/update/dst/subdir/nested.bin", "nest-old-v1");

        TestHelper helper = new TestHelper(container);
        helper.execute("/binary/local_file_binary_update_non_recursive_strict_checksum.conf");

        Assertions.assertEquals(
                "root-same-v1", readLocalFile("/tmp/seatunnel/update/dst/root.bin"));
        Assertions.assertEquals(
                "nest-old-v1", readLocalFile("/tmp/seatunnel/update/dst/subdir/nested.bin"));

        baseContainer.execInContainer("sh", "-c", "rm -rf /tmp/seatunnel/update");
    }

    @TestTemplate
    @DisabledOnContainer(
            value = {TestContainerId.SPARK_2_4},
            type = {EngineType.FLINK},
            disabledReason =
                    "Fink test is multi-node, LocalFile connector will use different containers for obtaining files")
    public void testLocalFileReadAndWriteWithSaveMode(TestContainer container)
            throws IOException, InterruptedException {
        TestHelper helper = new TestHelper(container);
        // test save_mode
        String path = "/tmp/seatunnel/localfile/json/fake";
        Assertions.assertEquals(getFileListFromContainer(path).size(), 0);
        helper.execute("/json/fake_to_local_file_json_save_mode.conf");
        Assertions.assertEquals(getFileListFromContainer(path).size(), 1);
        helper.execute("/json/fake_to_local_file_json_save_mode.conf");
        Assertions.assertEquals(getFileListFromContainer(path).size(), 1);
    }

    @TestTemplate
    @DisabledOnContainer(
            value = {},
            type = {EngineType.FLINK, EngineType.SPARK},
            disabledReason = "The configuration-only --check command is provided by Zeta")
    public void testConfigCheckAcceptsSinkOptions(TestContainer container)
            throws IOException, InterruptedException {
        Container.ExecResult csv =
                checkConfig(container, "/csv/fake_to_local_csv_quote_mode_check.conf");
        Assertions.assertEquals(0, csv.getExitCode(), csv.getStdout() + csv.getStderr());

        Container.ExecResult excel =
                checkConfig(container, "/excel/fake_to_local_excel_options_check.conf");
        Assertions.assertEquals(0, excel.getExitCode(), excel.getStdout() + excel.getStderr());

        // A misspelled key must still fail the check
        Container.ExecResult misspelled =
                checkConfig(container, "/csv/fake_to_local_csv_misspelled_option_check.conf");
        String output = misspelled.getStdout() + misspelled.getStderr();
        Assertions.assertNotEquals(0, misspelled.getExitCode(), output);
        Assertions.assertTrue(
                output.contains("unknown option keys: [csv_string_quote_mod]"), output);
    }

    private Container.ExecResult checkConfig(TestContainer container, String configResource)
            throws IOException, InterruptedException {
        container.executeExtraCommands(
                engineContainer ->
                        ContainerUtil.copyConnectorJarToContainer(
                                engineContainer,
                                configResource,
                                "seatunnel-connectors-v2",
                                "connector-",
                                "seatunnel",
                                "/tmp/seatunnel"));
        String configPath = "/tmp/seatunnel/config" + configResource;
        container.copyFileToContainer(configResource, configPath);
        return container.executeBaseCommand(new String[] {"--config", configPath, "--check"});
    }

    @SneakyThrows
    private List<String> getFileListFromContainer(String path) {
        String command = "ls -1 " + path;
        ExecCreateCmdResponse execCreateCmdResponse =
                dockerClient
                        .execCreateCmd(baseContainer.getContainerId())
                        .withCmd("sh", "-c", command)
                        .withAttachStdout(true)
                        .withAttachStderr(true)
                        .exec();

        ByteArrayOutputStream outputStream = new ByteArrayOutputStream();
        dockerClient
                .execStartCmd(execCreateCmdResponse.getId())
                .exec(new ExecStartResultCallback(outputStream, System.err))
                .awaitCompletion();

        String output = new String(outputStream.toByteArray(), StandardCharsets.UTF_8).trim();
        List<String> fileList = new ArrayList<>();
        log.info("container path file list is :{}", output);
        String[] files = output.split("\n");
        for (String file : files) {
            if (StringUtils.isNotEmpty(file)) {
                log.info("container path file name is :{}", file);
                fileList.add(file);
            }
        }
        return fileList;
    }

    @TestTemplate
    public void testLocalFileCatalog(TestContainer container)
            throws IOException, InterruptedException {
        final LocalFileCatalog localFileCatalog =
                new LocalFileCatalog(
                        new HadoopFileSystemProxy(new LocalFileHadoopConf()),
                        "/tmp/seatunnel/json/test1",
                        FileSystemType.LOCAL.getFileSystemPluginName());
        final TablePath tablePath = TablePath.DEFAULT;
        Assertions.assertFalse(localFileCatalog.tableExists(tablePath));
        localFileCatalog.createTable(null, null, false);
        Assertions.assertTrue(localFileCatalog.tableExists(tablePath));
        Assertions.assertFalse(localFileCatalog.isExistsData(tablePath));
        localFileCatalog.dropTable(tablePath, false);
        Assertions.assertFalse(localFileCatalog.tableExists(tablePath));
    }

    @TestTemplate
    @DisabledOnContainer(
            value = {},
            type = {EngineType.SPARK, EngineType.FLINK},
            disabledReason = "Savepoint restore uses the native Zeta reader lifecycle")
    public void testBoundedFileSavepointRestore(TestContainer container) throws Exception {
        String jobId = String.valueOf(JobIdGenerator.newJobId());
        String config = "/text/local_file_bounded_restore.conf";
        String root = "/tmp/seatunnel_mnt/bounded-restore";
        Container.ExecResult setup =
                baseContainer.execInContainer(
                        "sh",
                        "-c",
                        "rm -rf "
                                + root
                                + " && mkdir -p "
                                + root
                                + "/source "
                                + root
                                + "/output "
                                + root
                                + "/pending && i=1; while [ $i -le 120 ]; do echo $i > "
                                + root
                                + "/source/$i.txt; i=$((i+1)); done");
        Assertions.assertEquals(0, setup.getExitCode(), setup.getStderr());
        CompletableFuture<Container.ExecResult> firstRun =
                CompletableFuture.supplyAsync(
                        () -> {
                            try {
                                return container.executeJob(config, jobId);
                            } catch (Exception e) {
                                throw new RuntimeException(e);
                            }
                        });
        List<CompletableFuture<Container.ExecResult>> runs = new ArrayList<>();
        runs.add(firstRun);
        Throwable failure = null;
        try {
            Awaitility.await()
                    .atMost(120, TimeUnit.SECONDS)
                    .failFast(
                            "Bounded job ended before checkpointed partial output",
                            firstRun::isDone)
                    .untilAsserted(
                            () -> {
                                Assertions.assertTrue(
                                        container.getCompletedCheckpointCount(jobId) > 0);
                                int committed = readBoundedRestoreIds().size();
                                Assertions.assertTrue(
                                        committed > 0 && committed < 120,
                                        "Checkpoint must commit a proper subset before restore");
                            });
            Container.ExecResult savepoint = container.savepointJob(jobId);
            Assertions.assertEquals(0, savepoint.getExitCode(), savepoint.getStderr());
            Container.ExecResult stopped = firstRun.get(120, TimeUnit.SECONDS);
            Assertions.assertEquals(0, stopped.getExitCode(), stopped.getStderr());
            Assertions.assertTrue(
                    readBoundedRestoreIds().size() < 120,
                    "The saved job must still have unfinished file splits");
            CompletableFuture<Container.ExecResult> restored =
                    CompletableFuture.supplyAsync(
                            () -> {
                                try {
                                    return container.restoreJob(config, jobId);
                                } catch (Exception e) {
                                    throw new RuntimeException(e);
                                }
                            });
            runs.add(restored);
            Container.ExecResult completed = restored.get(180, TimeUnit.SECONDS);
            Assertions.assertEquals(0, completed.getExitCode(), completed.getStderr());
            List<Integer> expected = new ArrayList<>();
            for (int id = 1; id <= 120; id++) {
                expected.add(id);
            }
            List<Integer> actual = readBoundedRestoreIds();
            actual.sort(Integer::compareTo);
            Assertions.assertEquals(
                    expected,
                    actual,
                    "Restore must neither replay completed files nor lose pending splits");
        } catch (Exception | AssertionError e) {
            failure = e;
            throw e;
        } finally {
            try {
                List<String> terminal =
                        Lists.newArrayList("FINISHED", "FAILED", "CANCELED", "SAVEPOINT_DONE");
                String status = container.getJobStatus(jobId);
                if (status == null || "UNKNOWABLE".equals(status)) {
                    throw new IllegalStateException(
                            "Cannot confirm native termination; preserve fixture files");
                }
                if (!terminal.contains(status)) {
                    CompletableFuture<Container.ExecResult> cancellation =
                            CompletableFuture.supplyAsync(
                                    () -> {
                                        try {
                                            return container.cancelJob(jobId);
                                        } catch (Exception e) {
                                            throw new RuntimeException(e);
                                        }
                                    });
                    Container.ExecResult cancel = cancellation.get(30, TimeUnit.SECONDS);
                    Assertions.assertEquals(0, cancel.getExitCode(), cancel.getStderr());
                }
                Awaitility.await()
                        .atMost(120, TimeUnit.SECONDS)
                        .untilAsserted(
                                () ->
                                        Assertions.assertTrue(
                                                terminal.contains(container.getJobStatus(jobId)),
                                                "Keep fixture files until the native job is confirmed terminal"));
                for (CompletableFuture<Container.ExecResult> run : runs) {
                    if (!run.isDone()) {
                        run.get(120, TimeUnit.SECONDS);
                    }
                }
                Container.ExecResult cleanup =
                        baseContainer.execInContainer("sh", "-c", "rm -rf " + root);
                Assertions.assertEquals(0, cleanup.getExitCode(), cleanup.getStderr());
            } catch (Exception | AssertionError cleanupFailure) {
                if (failure != null) {
                    failure.addSuppressed(cleanupFailure);
                } else {
                    throw cleanupFailure;
                }
            }
        }
    }

    private List<Integer> readBoundedRestoreIds() throws IOException, InterruptedException {
        Container.ExecResult result =
                baseContainer.execInContainer(
                        "sh",
                        "-c",
                        "find /tmp/seatunnel_mnt/bounded-restore/output -type f "
                                + "! -name '.*' -exec awk '1' {} +");
        Assertions.assertEquals(0, result.getExitCode(), result.getStderr());
        List<Integer> ids = new ArrayList<>();
        for (String line : result.getStdout().split("\\R")) {
            if (!line.trim().isEmpty()) {
                ids.add(Integer.parseInt(line.trim()));
            }
        }
        return ids;
    }

    private void resetUpdateTestPath() throws IOException, InterruptedException {
        Container.ExecResult result =
                baseContainer.execInContainer(
                        "sh",
                        "-c",
                        "rm -rf /tmp/seatunnel/update && mkdir -p /tmp/seatunnel/update/src /tmp/seatunnel/update/dst /tmp/seatunnel/update/tmp");
        Assertions.assertEquals(0, result.getExitCode(), result.getStderr());
    }

    private void resetContinuousTestPath() throws IOException, InterruptedException {
        Container.ExecResult result =
                baseContainer.execInContainer(
                        "sh",
                        "-c",
                        "rm -rf /tmp/seatunnel/continuous && mkdir -p /tmp/seatunnel/continuous/src /tmp/seatunnel/continuous/dst /tmp/seatunnel/continuous/tmp /tmp/seatunnel/continuous/backup");
        Assertions.assertEquals(0, result.getExitCode(), result.getStderr());
    }

    private void putLocalFile(String filePath, String content)
            throws IOException, InterruptedException {
        String command =
                "mkdir -p $(dirname '"
                        + filePath
                        + "') && printf '"
                        + content
                        + "' > '"
                        + filePath
                        + "' && chmod 666 '"
                        + filePath
                        + "'";
        Container.ExecResult result = baseContainer.execInContainer("sh", "-c", command);
        Assertions.assertEquals(0, result.getExitCode(), result.getStderr());
    }

    private String readLocalFile(String filePath) throws IOException, InterruptedException {
        Container.ExecResult result =
                baseContainer.execInContainer("sh", "-c", "cat '" + filePath + "'");
        Assertions.assertEquals(0, result.getExitCode(), result.getStderr());
        return result.getStdout() == null ? "" : result.getStdout().trim();
    }

    private boolean isLocalFileExists(String filePath) throws IOException, InterruptedException {
        Container.ExecResult result =
                baseContainer.execInContainer("sh", "-c", "test -f '" + filePath + "'");
        return result.getExitCode() == 0;
    }

    private long getLocalFileMtimeSeconds(String filePath)
            throws IOException, InterruptedException {
        Container.ExecResult result =
                baseContainer.execInContainer("sh", "-c", "stat -c %Y '" + filePath + "'");
        Assertions.assertEquals(0, result.getExitCode(), result.getStderr());
        return Long.parseLong(result.getStdout().trim());
    }

    private boolean localFileExists(String filePath) throws IOException, InterruptedException {
        Container.ExecResult result =
                baseContainer.execInContainer(
                        "sh", "-c", "[ -f '" + filePath + "' ] && echo 1 || echo 0");
        Assertions.assertEquals(0, result.getExitCode(), result.getStderr());
        return "1".equals(result.getStdout().trim());
    }

    private long countLocalFiles(String directoryPath, String fileNamePattern)
            throws IOException, InterruptedException {
        String command =
                "if [ -d '"
                        + directoryPath
                        + "' ]; then find '"
                        + directoryPath
                        + "' -type f -name '"
                        + fileNamePattern
                        + "' | wc -l; else echo 0; fi";
        Container.ExecResult result = baseContainer.execInContainer("sh", "-c", command);
        Assertions.assertEquals(0, result.getExitCode(), result.getStderr());
        return Long.parseLong(result.getStdout().trim());
    }

    private void cancelContinuousJob(
            TestContainer container,
            String jobId,
            CompletableFuture<Container.ExecResult> jobFuture)
            throws IOException, InterruptedException {
        Container.ExecResult cancelResult = container.cancelJob(jobId);
        Assertions.assertEquals(0, cancelResult.getExitCode(), cancelResult.getStderr());

        Container.ExecResult execResult;
        try {
            execResult = jobFuture.get(120, TimeUnit.SECONDS);
        } catch (Exception e) {
            throw new RuntimeException("Wait continuous job exit failed.", e);
        }
        Assertions.assertEquals(0, execResult.getExitCode(), execResult.getStderr());
    }

    private Path convertToLzoFile(File file) throws IOException {
        LzopCodec lzo = new LzopCodec();
        Path path = Paths.get(file.getAbsolutePath() + ".lzo");
        OutputStream outputStream = lzo.createOutputStream(Files.newOutputStream(path));
        outputStream.write(Files.readAllBytes(file.toPath()));
        outputStream.close();
        return path;
    }

    private void createExcelHeaderProjectionFile(Path file) throws IOException {
        try (XSSFWorkbook workbook = new XSSFWorkbook();
                FileOutputStream output = new FileOutputStream(file.toFile())) {
            Sheet sheet = workbook.createSheet();
            sheet.createRow(0).createCell(0).setCellValue("header-b");
            sheet.getRow(0).createCell(1).setCellValue("header-a");
            sheet.getRow(0).createCell(2).setCellValue("header-c");
            sheet.createRow(1).createCell(0).setCellValue("value-b");
            sheet.getRow(1).createCell(1).setCellValue("value-a");
            sheet.getRow(1).createCell(2).setCellValue("value-c");
            workbook.write(output);
        }
    }

    public Path convertToZipFile(List<File> files, String name) throws IOException {
        if (files == null || files.isEmpty()) {
            throw new IllegalArgumentException("File list is empty or invalid");
        }

        File firstFile = files.get(0);
        Path zipFilePath = Paths.get(firstFile.getParent(), String.format("%s.zip", name));

        try (ZipOutputStream zos = new ZipOutputStream(Files.newOutputStream(zipFilePath))) {
            for (File file : files) {
                if (file.isDirectory()) {
                    Path dirPath = file.toPath();
                    Files.walkFileTree(
                            dirPath,
                            new SimpleFileVisitor<Path>() {
                                @Override
                                public FileVisitResult visitFile(
                                        Path file, BasicFileAttributes attrs) throws IOException {
                                    addToZipFile(file, dirPath.getParent(), zos);
                                    return FileVisitResult.CONTINUE;
                                }
                            });
                } else {
                    addToZipFile(file.toPath(), file.getParentFile().toPath(), zos);
                }
            }
        }

        return zipFilePath;
    }

    private void addToZipFile(Path file, Path baseDir, ZipOutputStream zos) throws IOException {
        Path relativePath = baseDir.relativize(file);
        ZipEntry zipEntry;

        if (relativePath.toString().contains(".")) {
            String fileName = relativePath.toString().split("\\.")[0];
            String suffix = relativePath.toString().split("\\.")[1];
            zipEntry =
                    new ZipEntry(
                            new Random().nextInt()
                                    + fileName
                                    + "_"
                                    + System.currentTimeMillis()
                                    + "."
                                    + suffix);
            zos.putNextEntry(zipEntry);
        }
        Files.copy(file, zos);
        zos.closeEntry();
    }

    public Path convertToTarFile(List<File> files, String name) throws IOException {
        if (files == null || files.isEmpty()) {
            throw new IllegalArgumentException("File list is empty or invalid");
        }

        File firstFile = files.get(0);
        Path tarFilePath = Paths.get(firstFile.getParent(), String.format("%s.tar", name));

        try (TarArchiveOutputStream tarOut =
                new TarArchiveOutputStream(Files.newOutputStream(tarFilePath))) {
            for (File file : files) {
                if (file.isDirectory()) {
                    Path dirPath = file.toPath();
                    Files.walkFileTree(
                            dirPath,
                            new SimpleFileVisitor<Path>() {
                                @Override
                                public FileVisitResult visitFile(
                                        Path file, BasicFileAttributes attrs) throws IOException {
                                    addToTarFile(file, dirPath.getParent(), tarOut);
                                    return FileVisitResult.CONTINUE;
                                }
                            });
                } else {
                    addToTarFile(file.toPath(), file.getParentFile().toPath(), tarOut);
                }
            }
        }

        return tarFilePath;
    }

    private void addToTarFile(Path file, Path baseDir, TarArchiveOutputStream tarOut)
            throws IOException {
        Path relativePath = baseDir.relativize(file);

        TarArchiveEntry tarEntry;
        if (relativePath.toString().contains(".")) {
            String fileName = relativePath.toString().split("\\.")[0];
            String suffix = relativePath.toString().split("\\.")[1];
            String entryName =
                    new Random().nextInt()
                            + fileName
                            + "_"
                            + System.currentTimeMillis()
                            + "."
                            + suffix;
            tarEntry = new TarArchiveEntry(file.toFile(), entryName);
        } else {
            tarEntry = new TarArchiveEntry(file.toFile(), relativePath.toString());
        }

        tarOut.putArchiveEntry(tarEntry);
        Files.copy(file, tarOut);
        tarOut.closeArchiveEntry();
    }

    public Path convertToTarGzFile(List<File> files, String name) throws IOException {
        if (files == null || files.isEmpty()) {
            throw new IllegalArgumentException("File list is empty or invalid");
        }

        File firstFile = files.get(0);
        Path tarGzFilePath = Paths.get(firstFile.getParent(), String.format("%s.tar.gz", name));

        // Create a GZIP output stream wrapping the tar output stream
        try (GZIPOutputStream gzipOut = new GZIPOutputStream(Files.newOutputStream(tarGzFilePath));
                TarArchiveOutputStream tarOut = new TarArchiveOutputStream(gzipOut)) {

            for (File file : files) {
                if (file.isDirectory()) {
                    Path dirPath = file.toPath();
                    Files.walkFileTree(
                            dirPath,
                            new SimpleFileVisitor<Path>() {
                                @Override
                                public FileVisitResult visitFile(
                                        Path file, BasicFileAttributes attrs) throws IOException {
                                    addToTarFile(file, dirPath.getParent(), tarOut);
                                    return FileVisitResult.CONTINUE;
                                }
                            });
                } else {
                    addToTarFile(file.toPath(), file.getParentFile().toPath(), tarOut);
                }
            }
        }

        return tarGzFilePath;
    }

    public Path convertToGzFile(List<File> files, String name) throws IOException {
        if (files == null || files.isEmpty()) {
            throw new IllegalArgumentException("File list is empty or invalid");
        }

        File firstFile = files.get(0);
        Path gzFilePath = Paths.get(firstFile.getParent(), String.format("%s.gz", name));

        try (FileInputStream fis = new FileInputStream(firstFile);
                FileOutputStream fos = new FileOutputStream(gzFilePath.toFile());
                GZIPOutputStream gzos = new GZIPOutputStream(fos)) {

            byte[] buffer = new byte[2048];
            int length;

            while ((length = fis.read(buffer)) > 0) {
                gzos.write(buffer, 0, length);
            }
            gzos.finish();
        } catch (IOException e) {
            e.printStackTrace();
        }
        return gzFilePath;
    }
}
