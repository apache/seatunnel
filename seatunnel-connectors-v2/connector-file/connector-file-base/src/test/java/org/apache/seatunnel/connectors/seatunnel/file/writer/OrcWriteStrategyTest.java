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

import org.apache.seatunnel.api.configuration.ReadonlyConfig;
import org.apache.seatunnel.api.source.Collector;
import org.apache.seatunnel.api.table.catalog.CatalogTableUtil;
import org.apache.seatunnel.api.table.type.BasicType;
import org.apache.seatunnel.api.table.type.DecimalType;
import org.apache.seatunnel.api.table.type.LocalTimeType;
import org.apache.seatunnel.api.table.type.SeaTunnelDataType;
import org.apache.seatunnel.api.table.type.SeaTunnelRow;
import org.apache.seatunnel.api.table.type.SeaTunnelRowType;
import org.apache.seatunnel.connectors.seatunnel.file.config.CompressFormat;
import org.apache.seatunnel.connectors.seatunnel.file.config.FileFormat;
import org.apache.seatunnel.connectors.seatunnel.file.exception.FileConnectorException;
import org.apache.seatunnel.connectors.seatunnel.file.sink.config.FileSinkConfig;
import org.apache.seatunnel.connectors.seatunnel.file.sink.writer.OrcWriteStrategy;
import org.apache.seatunnel.connectors.seatunnel.file.source.reader.OrcReadStrategy;
import org.apache.seatunnel.connectors.seatunnel.file.util.LocalFileSystemConf;

import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.fs.FSDataInputStream;
import org.apache.hadoop.fs.RawLocalFileSystem;
import org.apache.hadoop.fs.permission.FsPermission;
import org.apache.hadoop.security.UserGroupInformation;
import org.apache.orc.OrcFile;
import org.apache.orc.Reader;
import org.apache.orc.Writer;

import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.condition.DisabledOnOs;
import org.junit.jupiter.api.condition.OS;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import lombok.extern.slf4j.Slf4j;

import java.io.IOException;
import java.io.OutputStream;
import java.math.BigDecimal;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;
import java.time.LocalDateTime;
import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.stream.Collectors;
import java.util.stream.Stream;

import static org.apache.hadoop.fs.CommonConfigurationKeysPublic.FS_DEFAULT_NAME_DEFAULT;

@Slf4j
public class OrcWriteStrategyTest {
    private static final String TMP_PATH = "file:///tmp/seatunnel/orc/batch/test";
    private static final int ORC_WRITE_NUMBER = 2000;

    @Test
    public void testZstdCompressionMapping() {
        Assertions.assertEquals("ZSTD", CompressFormat.ZSTD.getOrcCompression().name());
    }

    @ParameterizedTest
    @ValueSource(strings = {"ZSTD", "SNAPPY", "NONE", "ZLIB", "LZ4"})
    public void testOrcCompressionRoundTrip(String codec, @TempDir Path directory)
            throws Exception {
        String tmpPath = directory.resolve("pending").toUri().toString();
        Map<String, Object> config = new HashMap<>();
        config.put("tmp_path", tmpPath);
        config.put("path", directory.resolve("output").toUri().toString());
        config.put("file_format_type", FileFormat.ORC.name());
        config.put("compress_codec", codec);
        SeaTunnelRowType rowType =
                new SeaTunnelRowType(
                        new String[] {"id", "name", "amount", "created_at"},
                        new SeaTunnelDataType[] {
                            BasicType.INT_TYPE,
                            BasicType.STRING_TYPE,
                            new DecimalType(10, 2),
                            LocalTimeType.LOCAL_DATE_TIME_TYPE
                        });
        LocalDateTime timestamp = LocalDateTime.of(2026, 10, 21, 12, 34, 56, 123456789);
        LocalFileSystemConf.LocalConf hadoopConf =
                new LocalFileSystemConf.LocalConf(FS_DEFAULT_NAME_DEFAULT) {
                    @Override
                    public String getFsHdfsImpl() {
                        return JavaLocalFileSystem.class.getName();
                    }
                };
        OrcWriteStrategy writer =
                new OrcWriteStrategy(new FileSinkConfig(ReadonlyConfig.fromMap(config), rowType));
        try {
            writer.setCatalogTable(
                    CatalogTableUtil.getCatalogTable("test", null, null, "test", rowType));
            writer.init(hadoopConf, "compression", "compression", 0);
            writer.beginTransaction(1L);
            writer.write(
                    new SeaTunnelRow(
                            new Object[] {1, "alpha", new BigDecimal("123.45"), timestamp}));
            writer.write(new SeaTunnelRow(new Object[] {2, "\u4e2d\u6587", null, null}));
            writer.write(
                    new SeaTunnelRow(new Object[] {3, null, new BigDecimal("-0.01"), timestamp}));
            writer.finishAndCloseFile();
        } finally {
            writer.close();
        }

        OrcReadStrategy reader = new OrcReadStrategy();
        try {
            reader.init(hadoopConf);
            List<String> files;
            try (Stream<Path> paths = Files.walk(directory)) {
                files =
                        paths.filter(path -> path.toString().endsWith(".orc"))
                                .map(path -> path.toUri().toString())
                                .collect(Collectors.toList());
            }
            Assertions.assertEquals(1, files.size());
            String file = files.get(0);
            // A round trip alone would also pass when ZSTD is silently mapped to NONE.
            try (Reader footer =
                    OrcFile.createReader(
                            new org.apache.hadoop.fs.Path(file),
                            OrcFile.readerOptions(new Configuration()))) {
                Assertions.assertEquals(codec, footer.getCompressionKind().name());
                Assertions.assertEquals(3, footer.getNumberOfRows());
            }
            Assertions.assertEquals(rowType, reader.getSeaTunnelRowTypeInfo(file));
            List<SeaTunnelRow> rows = new ArrayList<>();
            reader.read(
                    file,
                    "test",
                    new Collector<SeaTunnelRow>() {
                        @Override
                        public void collect(SeaTunnelRow record) {
                            rows.add(record);
                        }

                        @Override
                        public Object getCheckpointLock() {
                            return null;
                        }
                    });
            Assertions.assertEquals(3, rows.size());
            Assertions.assertArrayEquals(
                    new Object[] {1, "alpha", new BigDecimal("123.45"), timestamp},
                    rows.get(0).getFields());
            Assertions.assertArrayEquals(
                    new Object[] {2, "\u4e2d\u6587", null, null}, rows.get(1).getFields());
            Assertions.assertArrayEquals(
                    new Object[] {3, null, new BigDecimal("-0.01"), timestamp},
                    rows.get(2).getFields());
        } finally {
            reader.close();
        }
    }

    /**
     * The ORC writer must be created under the identity the proxy authenticated at initialization,
     * so that {@code OrcFile.createWriter} runs in the authenticated UGI context (the Kerberos
     * login or the remote-user proxy) instead of the raw process user. On a cross-cluster Kerberos
     * setup the process user belongs to the source cluster and cannot open files on the target
     * cluster, see https://github.com/apache/seatunnel/issues/10630
     */
    @Test
    public void testOrcWriterCreatedInsideAuthenticatedUserContext(@TempDir Path directory)
            throws Exception {
        String remoteUser = "orc-remote-user";
        UgiCapturingLocalFileSystem.streamCreatorUgis.clear();

        String tmpPath = directory.resolve("pending").toUri().toString();
        Map<String, Object> config = new HashMap<>();
        config.put("tmp_path", tmpPath);
        config.put("path", directory.resolve("output").toUri().toString());
        config.put("file_format_type", FileFormat.ORC.name());

        SeaTunnelRowType rowType =
                new SeaTunnelRowType(
                        new String[] {"value"}, new SeaTunnelDataType[] {BasicType.STRING_TYPE});
        LocalFileSystemConf.LocalConf hadoopConf =
                new LocalFileSystemConf.LocalConf(FS_DEFAULT_NAME_DEFAULT) {
                    @Override
                    public String getFsHdfsImpl() {
                        return UgiCapturingLocalFileSystem.class.getName();
                    }
                };
        hadoopConf.setRemoteUser(remoteUser);

        OrcWriteStrategy writer =
                new OrcWriteStrategy(new FileSinkConfig(ReadonlyConfig.fromMap(config), rowType));
        try {
            writer.setCatalogTable(
                    CatalogTableUtil.getCatalogTable("test", null, null, "test", rowType));
            writer.init(hadoopConf, "auth-context", "auth-context", 0);
            writer.beginTransaction(1L);
            writer.write(new SeaTunnelRow(new Object[] {"row-under-remote-user"}));
            writer.finishAndCloseFile();
        } finally {
            writer.close();
        }

        // The stream behind the ORC writer must have been created while the remote-user proxy
        // UGI was installed on the thread, not under the raw process user.
        Assertions.assertFalse(
                UgiCapturingLocalFileSystem.streamCreatorUgis.isEmpty(),
                "no output stream was created; the capture wired into the test file system is"
                        + " broken");
        for (UserGroupInformation creator : UgiCapturingLocalFileSystem.streamCreatorUgis) {
            Assertions.assertEquals(
                    remoteUser,
                    creator.getUserName(),
                    "ORC writer output stream must be created under the remote user, but was"
                            + " created under ["
                            + creator.getUserName()
                            + "]");
        }

        // And the file written under the proxy UGI is still a readable ORC file.
        OrcReadStrategy reader = new OrcReadStrategy();
        try {
            reader.init(hadoopConf);
            List<String> files;
            try (Stream<Path> paths = Files.walk(directory)) {
                files =
                        paths.filter(path -> path.toString().endsWith(".orc"))
                                .map(path -> path.toUri().toString())
                                .collect(Collectors.toList());
            }
            Assertions.assertEquals(1, files.size());
            Assertions.assertEquals(rowType, reader.getSeaTunnelRowTypeInfo(files.get(0)));
            List<SeaTunnelRow> rows = new ArrayList<>();
            reader.read(
                    files.get(0),
                    "test",
                    new Collector<SeaTunnelRow>() {
                        @Override
                        public void collect(SeaTunnelRow record) {
                            rows.add(record);
                        }

                        @Override
                        public Object getCheckpointLock() {
                            return null;
                        }
                    });
            Assertions.assertEquals(1, rows.size());
            Assertions.assertEquals("row-under-remote-user", rows.get(0).getField(0));
        } finally {
            reader.close();
        }
    }

    /**
     * Every new ORC file must reuse the identity the proxy authenticated at initialization: a fresh
     * login per file would create a new UGI instance for each writer and serialize file opens under
     * the JVM-wide login lock. See the review of #14074 (issue 1).
     */
    @Test
    public void testOrcWriterReusesInitializedAuthenticationAcrossFiles(@TempDir Path directory)
            throws Exception {
        String remoteUser = "orc-remote-user";
        UgiCapturingLocalFileSystem.streamCreatorUgis.clear();
        UgiCapturingLocalFileSystem.streamCreatorSubjects.clear();
        Files.createDirectories(directory.resolve("pending"));

        String tmpPath = directory.resolve("pending").toUri().toString();
        Map<String, Object> config = new HashMap<>();
        config.put("tmp_path", tmpPath);
        config.put("path", directory.resolve("output").toUri().toString());
        config.put("file_format_type", FileFormat.ORC.name());

        SeaTunnelRowType rowType =
                new SeaTunnelRowType(
                        new String[] {"value"}, new SeaTunnelDataType[] {BasicType.STRING_TYPE});
        LocalFileSystemConf.LocalConf hadoopConf =
                new LocalFileSystemConf.LocalConf(FS_DEFAULT_NAME_DEFAULT) {
                    @Override
                    public String getFsHdfsImpl() {
                        return UgiCapturingLocalFileSystem.class.getName();
                    }
                };
        hadoopConf.setRemoteUser(remoteUser);

        OrcWriteStrategy writer =
                new OrcWriteStrategy(new FileSinkConfig(ReadonlyConfig.fromMap(config), rowType));
        try {
            writer.setCatalogTable(
                    CatalogTableUtil.getCatalogTable("test", null, null, "test", rowType));
            writer.init(hadoopConf, "auth-reuse", "auth-reuse", 0);
            writer.beginTransaction(1L);
            // two distinct output files -> two writer creations on one initialized proxy
            Writer first =
                    writer.getOrCreateOutputStream(
                            new org.apache.hadoop.fs.Path(
                                            directory
                                                    .resolve("pending")
                                                    .resolve("part-0.orc")
                                                    .toUri()
                                                    .toString())
                                    .toString());
            Writer second =
                    writer.getOrCreateOutputStream(
                            new org.apache.hadoop.fs.Path(
                                            directory
                                                    .resolve("pending")
                                                    .resolve("part-1.orc")
                                                    .toUri()
                                                    .toString())
                                    .toString());
            Assertions.assertNotNull(first);
            Assertions.assertNotNull(second);
            Assertions.assertNotSame(first, second);
        } finally {
            writer.close();
        }

        Assertions.assertTrue(
                UgiCapturingLocalFileSystem.streamCreatorUgis.size() >= 2,
                "expected at least two writer creations, got "
                        + UgiCapturingLocalFileSystem.streamCreatorUgis.size());
        for (UserGroupInformation creator : UgiCapturingLocalFileSystem.streamCreatorUgis) {
            Assertions.assertEquals(
                    remoteUser, creator.getUserName(), "every writer must use the remote user");
        }
        // getCurrentUser() wraps the active subject in a fresh UGI instance on every call, so the
        // identity to compare is the Subject: a fresh per-file login creates a new subject for
        // each writer, while reusing the initialized identity keeps one subject.
        Assertions.assertFalse(
                UgiCapturingLocalFileSystem.streamCreatorSubjects.isEmpty(),
                "no subject was captured; the capture wired into the test file system is broken");
        javax.security.auth.Subject firstSubject =
                UgiCapturingLocalFileSystem.streamCreatorSubjects.get(0);
        for (javax.security.auth.Subject subject :
                UgiCapturingLocalFileSystem.streamCreatorSubjects) {
            Assertions.assertSame(
                    firstSubject,
                    subject,
                    "every ORC writer must reuse the subject the proxy authenticated at"
                            + " initialization instead of logging in per file");
        }
    }

    @Test
    public void testOrcStructSchemaPreservesFieldCase() {
        SeaTunnelRowType structType =
                new SeaTunnelRowType(
                        new String[] {"MD5"}, new SeaTunnelDataType[] {BasicType.STRING_TYPE});

        org.apache.orc.TypeDescription structSchema =
                OrcWriteStrategy.buildFieldWithRowType(structType);

        Assertions.assertEquals("MD5", structSchema.getFieldNames().get(0));
    }

    @DisabledOnOs(OS.WINDOWS)
    @Test
    public void testOrcNestedFieldCaseRoundTrip() throws Exception {
        String tmpPath = "file:///tmp/seatunnel/orc/nested/test";
        Map<String, Object> writeConfig = new HashMap<>();
        writeConfig.put("tmp_path", tmpPath);
        writeConfig.put("path", "file:///tmp/seatunnel/orc/nested");
        writeConfig.put("file_format_type", FileFormat.ORC.name());

        SeaTunnelRowType nestedFieldType =
                new SeaTunnelRowType(
                        new String[] {"MD5"}, new SeaTunnelDataType[] {BasicType.STRING_TYPE});
        SeaTunnelRowType writeRowType =
                new SeaTunnelRowType(
                        new String[] {"payload"}, new SeaTunnelDataType[] {nestedFieldType});
        FileSinkConfig writeSinkConfig =
                new FileSinkConfig(ReadonlyConfig.fromMap(writeConfig), writeRowType);
        OrcWriteStrategy writeStrategy = new OrcWriteStrategy(writeSinkConfig);

        LocalFileSystemConf.LocalConf hadoopConf =
                new LocalFileSystemConf.LocalConf(FS_DEFAULT_NAME_DEFAULT);
        writeStrategy.setCatalogTable(
                CatalogTableUtil.getCatalogTable("test", null, null, "test", writeRowType));
        writeStrategy.init(hadoopConf, "test1", "test1", 0);
        writeStrategy.beginTransaction(1L);

        SeaTunnelRow nestedValue = new SeaTunnelRow(new Object[] {"abc123"});
        writeStrategy.write(new SeaTunnelRow(new Object[] {nestedValue}));
        writeStrategy.finishAndCloseFile();
        writeStrategy.close();

        OrcReadStrategy readStrategy = new OrcReadStrategy();
        readStrategy.init(hadoopConf);
        List<String> readFiles = readStrategy.getFileNamesByPath(tmpPath);
        Assertions.assertEquals(1, readFiles.size());
        String readFilePath = readFiles.get(0);

        SeaTunnelRowType readRowType = readStrategy.getSeaTunnelRowTypeInfo(readFilePath);
        Assertions.assertEquals(1, readRowType.getTotalFields());
        SeaTunnelDataType<?> nestedReadType = readRowType.getFieldType(0);
        Assertions.assertTrue(nestedReadType instanceof SeaTunnelRowType);
        SeaTunnelRowType nestedReadRowType = (SeaTunnelRowType) nestedReadType;
        Assertions.assertArrayEquals(new String[] {"MD5"}, nestedReadRowType.getFieldNames());

        List<SeaTunnelRow> readRows = new ArrayList<>();
        Collector<SeaTunnelRow> readCollector =
                new Collector<SeaTunnelRow>() {
                    @Override
                    public void collect(SeaTunnelRow record) {
                        readRows.add(record);
                    }

                    @Override
                    public Object getCheckpointLock() {
                        return null;
                    }
                };
        readStrategy.read(readFilePath, "test", readCollector);
        Assertions.assertEquals(1, readRows.size());
        SeaTunnelRow readRow = readRows.get(0);
        Object nestedObj = readRow.getField(0);
        Assertions.assertTrue(nestedObj instanceof SeaTunnelRow);
        SeaTunnelRow nestedRead = (SeaTunnelRow) nestedObj;
        Assertions.assertEquals("abc123", nestedRead.getField(0));
        readStrategy.close();
    }

    @DisabledOnOs(OS.WINDOWS)
    @Test
    public void testCloseWriterWhenRollingFile() throws Exception {
        String tmpPath = "file:///tmp/seatunnel/orc/rolling/test-" + System.nanoTime();
        Map<String, Object> writeConfig = new HashMap<>();
        writeConfig.put("tmp_path", tmpPath);
        writeConfig.put("path", "file:///tmp/seatunnel/orc/rolling");
        writeConfig.put("file_format_type", FileFormat.ORC.name());
        writeConfig.put("batch_size", 1);

        SeaTunnelRowType rowType =
                new SeaTunnelRowType(
                        new String[] {"value"}, new SeaTunnelDataType[] {BasicType.STRING_TYPE});
        OrcWriteStrategy writeStrategy =
                new OrcWriteStrategy(
                        new FileSinkConfig(ReadonlyConfig.fromMap(writeConfig), rowType));
        LocalFileSystemConf.LocalConf hadoopConf =
                new LocalFileSystemConf.LocalConf(FS_DEFAULT_NAME_DEFAULT);
        writeStrategy.setCatalogTable(
                CatalogTableUtil.getCatalogTable("test", null, null, "test", rowType));
        writeStrategy.init(hadoopConf, "rolling-test", "rolling-test", 0);
        writeStrategy.beginTransaction(1L);

        writeStrategy.write(new SeaTunnelRow(new Object[] {"first"}));
        writeStrategy.write(new SeaTunnelRow(new Object[] {"second"}));

        OrcReadStrategy readStrategy = new OrcReadStrategy();
        readStrategy.init(hadoopConf);
        List<String> readFiles = readStrategy.getFileNamesByPath(tmpPath);
        Assertions.assertEquals(1, readFiles.size());
        String rolledFile = readFiles.get(0);
        Assertions.assertTrue(rolledFile.endsWith("_0.orc"));
        readStrategy.getSeaTunnelRowTypeInfo(rolledFile);
        List<String> values = new ArrayList<>();
        readStrategy.read(rolledFile, "test", collectorForFirstField(values));
        Assertions.assertEquals(java.util.Arrays.asList("first"), values);

        writeStrategy.finishAndCloseFile();
        writeStrategy.close();
        Assertions.assertEquals(2, readStrategy.getFileNamesByPath(tmpPath).size());
        readStrategy.close();
    }

    @DisabledOnOs(OS.WINDOWS)
    @Test
    public void testOrcWriteWithBatch() throws Exception {
        Map<String, Object> writeConfig = new HashMap<>();
        writeConfig.put("tmp_path", TMP_PATH);
        writeConfig.put("path", "file:///tmp/seatunnel/orc/batch");
        writeConfig.put("file_format_type", FileFormat.ORC.name());

        SeaTunnelRowType writeRowType =
                new SeaTunnelRowType(
                        new String[] {"f1_text"},
                        new SeaTunnelDataType[] {
                            BasicType.STRING_TYPE,
                        });
        FileSinkConfig writeSinkConfig =
                new FileSinkConfig(ReadonlyConfig.fromMap(writeConfig), writeRowType);
        OrcWriteStrategy writeStrategy = new OrcWriteStrategy(writeSinkConfig);

        LocalFileSystemConf.LocalConf hadoopConf =
                new LocalFileSystemConf.LocalConf(FS_DEFAULT_NAME_DEFAULT);
        writeStrategy.setCatalogTable(
                CatalogTableUtil.getCatalogTable("test", null, null, "test", writeRowType));
        writeStrategy.init(hadoopConf, "test1", "test1", 0);
        writeStrategy.beginTransaction(1L);
        for (int i = 0; i < ORC_WRITE_NUMBER; i++) {
            writeStrategy.write(new SeaTunnelRow(new Object[] {"test_" + i}));
        }
        writeStrategy.finishAndCloseFile();
        writeStrategy.close();

        OrcReadStrategy readStrategy = new OrcReadStrategy();
        readStrategy.init(hadoopConf);
        List<String> readFiles = readStrategy.getFileNamesByPath(TMP_PATH);
        Assertions.assertEquals(1, readFiles.size());
        String readFilePath = readFiles.get(0);

        SeaTunnelRowType readRowType = readStrategy.getSeaTunnelRowTypeInfo(readFilePath);
        Assertions.assertEquals(
                BasicType.STRING_TYPE.getSqlType(), readRowType.getFieldType(0).getSqlType());
        List<SeaTunnelRow> readRows = new ArrayList<>();
        Collector<SeaTunnelRow> readCollector =
                new Collector<SeaTunnelRow>() {
                    @Override
                    public void collect(SeaTunnelRow record) {
                        Assertions.assertTrue(record.getField(0) instanceof String);
                        readRows.add(record);
                    }

                    @Override
                    public Object getCheckpointLock() {
                        return null;
                    }
                };
        readStrategy.read(readFilePath, "test", readCollector);
        Assertions.assertEquals(ORC_WRITE_NUMBER, readRows.size());
        readStrategy.close();
    }

    private static Collector<SeaTunnelRow> collectorForFirstField(List<String> values) {
        return new Collector<SeaTunnelRow>() {
            @Override
            public void collect(SeaTunnelRow record) {
                values.add((String) record.getField(0));
            }

            @Override
            public Object getCheckpointLock() {
                return null;
            }
        };
    }

    /** Uses real local files without requiring Hadoop's native Windows permission utilities. */
    public static class JavaLocalFileSystem extends RawLocalFileSystem {
        private final List<FSDataInputStream> inputs = new ArrayList<>();

        @Override
        public FSDataInputStream open(org.apache.hadoop.fs.Path path, int bufferSize)
                throws IOException {
            FSDataInputStream input = super.open(path, bufferSize);
            inputs.add(input);
            return input;
        }

        @Override
        public void close() throws IOException {
            try {
                for (FSDataInputStream input : inputs) {
                    input.close();
                }
            } finally {
                super.close();
            }
        }

        @Override
        public boolean mkdirs(org.apache.hadoop.fs.Path path) throws IOException {
            Files.createDirectories(pathToFile(path).toPath());
            return true;
        }

        @Override
        public boolean mkdirs(org.apache.hadoop.fs.Path path, FsPermission permission)
                throws IOException {
            Files.createDirectories(pathToFile(path).toPath());
            return true;
        }

        @Override
        protected OutputStream createOutputStreamWithMode(
                org.apache.hadoop.fs.Path path, boolean overwrite, FsPermission permission)
                throws IOException {
            if (overwrite) {
                return Files.newOutputStream(pathToFile(path).toPath());
            }
            return Files.newOutputStream(
                    pathToFile(path).toPath(),
                    StandardOpenOption.CREATE_NEW,
                    StandardOpenOption.WRITE);
        }
    }

    /**
     * Records the UGI the ORC writer's output stream was created under, see {@link
     * OrcWriteStrategyTest#testOrcWriterCreatedInsideAuthenticatedUserContext} and {@link
     * OrcWriteStrategyTest#testOrcWriterReusesInitializedAuthenticationAcrossFiles}.
     */
    public static class UgiCapturingLocalFileSystem extends JavaLocalFileSystem {
        static final List<UserGroupInformation> streamCreatorUgis =
                Collections.synchronizedList(new ArrayList<>());

        static final List<javax.security.auth.Subject> streamCreatorSubjects =
                Collections.synchronizedList(new ArrayList<>());

        @Override
        protected OutputStream createOutputStreamWithMode(
                org.apache.hadoop.fs.Path path, boolean overwrite, FsPermission permission)
                throws IOException {
            streamCreatorUgis.add(UserGroupInformation.getCurrentUser());
            streamCreatorSubjects.add(
                    javax.security.auth.Subject.getSubject(
                            java.security.AccessController.getContext()));
            return super.createOutputStreamWithMode(path, overwrite, permission);
        }
    }

    @DisabledOnOs(OS.WINDOWS)
    @Test
    public void testOrcDecimalThatDoesNotFitTheColumnFailsInsteadOfBeingWrittenAsNull()
            throws Exception {
        // HiveDecimal.create returns null above ORC's maximum precision of 38, and
        // DecimalColumnVector.set internally calls enforcePrecisionScale, which returns null when
        // the value does not fit the column actually declared. Neither returns an error, so an
        // unchecked conversion wrote the row with the value silently replaced by null.

        // In range, the control: this must keep working unchanged.
        Assertions.assertEquals(
                new BigDecimal("123.45"),
                writeOneDecimalAndReadItBack("fits", 10, 2, new BigDecimal("123.45")));

        // Wider than the DECLARED column. This is the reachable case: an inferred or narrow
        // precision from a JDBC catalog or a sampled schema, not a hand-written decimal(38,0).
        FileConnectorException overDeclared =
                Assertions.assertThrows(
                        FileConnectorException.class,
                        () ->
                                writeOneDecimalAndReadItBack(
                                        "over-declared", 10, 2, new BigDecimal("12345678901234")),
                        "a value wider than the declared column must fail, not be nulled");
        Assertions.assertTrue(
                overDeclared.getMessage().contains("12345678901234")
                        && overDeclared.getMessage().contains("decimal(10,2)"),
                "the failure must name the value and the target column, but was: "
                        + overDeclared.getMessage());

        // Beyond ORC's own maximum precision of 38.
        FileConnectorException beyondOrcMax =
                Assertions.assertThrows(
                        FileConnectorException.class,
                        () ->
                                writeOneDecimalAndReadItBack(
                                        "beyond-orc-max",
                                        38,
                                        0,
                                        new BigDecimal("123456789012345678901234567890123456789")),
                        "a value beyond ORC's maximum precision of 38 must fail, not be nulled");
        Assertions.assertTrue(
                beyondOrcMax.getMessage().contains("decimal(38,0)"),
                "the failure must name the target column, but was: " + beyondOrcMax.getMessage());
    }

    /**
     * Writes one decimal into a declared {@code decimal(precision,scale)} column and reads back.
     */
    private static BigDecimal writeOneDecimalAndReadItBack(
            String tag, int precision, int scale, BigDecimal value) throws Exception {
        // A fresh directory per invocation, like testCloseWriterWhenRollingFile does, so output
        // left behind by an earlier run cannot make the single-file assertion below depend on
        // the state of /tmp.
        String base = "file:///tmp/seatunnel/orc/decimal-" + tag + "-" + System.nanoTime();
        String tmpPath = base + "/test";
        Map<String, Object> writeConfig = new HashMap<>();
        writeConfig.put("tmp_path", tmpPath);
        writeConfig.put("path", base);
        writeConfig.put("file_format_type", FileFormat.ORC.name());

        SeaTunnelRowType writeRowType =
                new SeaTunnelRowType(
                        new String[] {"f1_decimal"},
                        new SeaTunnelDataType[] {new DecimalType(precision, scale)});
        FileSinkConfig writeSinkConfig =
                new FileSinkConfig(ReadonlyConfig.fromMap(writeConfig), writeRowType);
        OrcWriteStrategy writeStrategy = new OrcWriteStrategy(writeSinkConfig);
        LocalFileSystemConf.LocalConf hadoopConf =
                new LocalFileSystemConf.LocalConf(FS_DEFAULT_NAME_DEFAULT);
        writeStrategy.setCatalogTable(
                CatalogTableUtil.getCatalogTable("test", null, null, "test", writeRowType));
        writeStrategy.init(hadoopConf, tag, tag, 0);
        try {
            writeStrategy.beginTransaction(1L);
            writeStrategy.write(new SeaTunnelRow(new Object[] {value}));
            writeStrategy.finishAndCloseFile();
        } finally {
            try {
                writeStrategy.close();
            } catch (Exception closeFailure) {
                // The two failing cases leave the writer mid-transaction. Closing it can raise
                // again, and that must not replace the FileConnectorException under assertion.
                log.debug("closing the ORC write strategy after a failed write", closeFailure);
            }
        }

        OrcReadStrategy readStrategy = new OrcReadStrategy();
        readStrategy.init(hadoopConf);
        List<String> readFiles = readStrategy.getFileNamesByPath(tmpPath);
        Assertions.assertEquals(1, readFiles.size());
        readStrategy.getSeaTunnelRowTypeInfo(readFiles.get(0));
        List<SeaTunnelRow> readRows = new ArrayList<>();
        readStrategy.read(
                readFiles.get(0),
                "test",
                new Collector<SeaTunnelRow>() {
                    @Override
                    public void collect(SeaTunnelRow record) {
                        readRows.add(record);
                    }

                    @Override
                    public Object getCheckpointLock() {
                        return null;
                    }
                });
        readStrategy.close();
        Assertions.assertEquals(1, readRows.size());
        return (BigDecimal) readRows.get(0).getField(0);
    }
}
