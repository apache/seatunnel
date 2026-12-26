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

package org.apache.seatunnel.file;

import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.condition.DisabledOnOs;
import org.junit.jupiter.api.condition.OS;
import org.junit.jupiter.api.io.TempDir;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.FileVisitOption;
import java.nio.file.FileVisitResult;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.nio.file.SimpleFileVisitor;
import java.nio.file.attribute.BasicFileAttributes;
import java.util.Arrays;
import java.util.Collections;
import java.util.EnumSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertEquals;

@DisabledOnOs(OS.WINDOWS)
@Tag("architecture")
public class AllFileSpecificationCheckTest {

    private static final List<String> SKIPPED_DIRECTORIES =
            Arrays.asList("target", "node_modules", "node", "tmp");

    private static Map<String, List<String>> fileContents;

    /** Reads the repository files needed by the specification checks. */
    @BeforeAll
    public static void beforeAll() throws IOException {
        fileContents = readFileContents(Paths.get(".."));
    }

    /** Reads candidate text files while pruning generated and temporary directories. */
    private static Map<String, List<String>> readFileContents(Path root) throws IOException {
        List<String> fileTypesCanNotRead =
                Arrays.asList(
                        "parquet", "orc", "xlsx", "xls", "png", "jar", "lzo", "zip", "ico", "jks",
                        "pdf", "pyc");
        List<String> fileCanNotRead =
                Arrays.asList(
                        "seatunnel-connectors-v2/connector-file/connector-file-base/src/test/resources/encoding/gbk.json",
                        "seatunnel-connectors-v2/connector-file/connector-file-base/src/test/resources/encoding/gbk.xml",
                        "seatunnel-connectors-v2/connector-file/connector-file-base/src/test/resources/encoding/gbk_use_attr_format.xml",
                        "seatunnel-connectors-v2/connector-file/connector-file-base/src/test/resources/encoding/gbk.txt",
                        "seatunnel-e2e/seatunnel-connector-v2-e2e/connector-file-local-e2e/src/test/resources/json/e2e_gbk.json",
                        "seatunnel-e2e/seatunnel-connector-v2-e2e/connector-file-local-e2e/src/test/resources/text/e2e_gbk.txt");

        Map<String, List<String>> contents = new LinkedHashMap<>();
        Files.walkFileTree(
                root,
                EnumSet.of(FileVisitOption.FOLLOW_LINKS),
                Integer.MAX_VALUE,
                new SimpleFileVisitor<Path>() {
                    /** Skips hidden directories and generated output below the scan root. */
                    @Override
                    public FileVisitResult preVisitDirectory(
                            Path directory, BasicFileAttributes attributes) {
                        if (!directory.equals(root)) {
                            String name = directory.getFileName().toString();
                            if (name.startsWith(".") || SKIPPED_DIRECTORIES.contains(name)) {
                                return FileVisitResult.SKIP_SUBTREE;
                            }
                        }
                        return FileVisitResult.CONTINUE;
                    }

                    /** Reads each candidate using its repository-relative path as the key. */
                    @Override
                    public FileVisitResult visitFile(Path file, BasicFileAttributes attributes)
                            throws IOException {
                        String name = file.getFileName().toString();
                        String extension = name.substring(name.lastIndexOf('.') + 1);
                        String relative = root.relativize(file).toString();
                        if (attributes.isRegularFile()
                                && !name.startsWith(".")
                                && !fileTypesCanNotRead.contains(extension)
                                && !fileCanNotRead.contains(relative)) {
                            try {
                                contents.put(
                                        relative, Files.readAllLines(file, StandardCharsets.UTF_8));
                            } catch (IOException e) {
                                throw new IOException("Failed to read file " + file, e);
                            }
                        }
                        return FileVisitResult.CONTINUE;
                    }
                });
        return contents;
    }

    /**
     * Skips local binary data below a nested temporary directory and still scans repository text.
     *
     * @param root temporary repository root
     * @throws IOException if the fixture cannot be written or scanned
     */
    @Test
    void skipsLocalBinaryDataInTemporaryDirectories(@TempDir Path root) throws IOException {
        Path localData = root.resolve("examples/tmp/edge-agent-data");
        Files.createDirectories(localData);
        Files.write(localData.resolve("wal.db"), new byte[] {(byte) 0xff});
        List<String> lines = Collections.singletonList("env {}");
        Files.write(root.resolve("tmp-example.conf"), lines, StandardCharsets.UTF_8);

        assertEquals(Collections.singletonMap("tmp-example.conf", lines), readFileContents(root));
    }

    /**
     * Rejects the deprecated {@code source_table_name} and {@code result_table_name} keys in
     * scanned repository files outside changelogs and the compatibility allowlist.
     */
    @Test
    public void testFileNotContainsSourceTableNameAndResultTableName() {
        List<String> whiteList =
                Arrays.asList(
                        "docs/zh/connectors/common-options/source-common-options.md",
                        "docs/zh/connectors/common-options/sink-common-options.md",
                        "docs/zh/transforms/common-options/common-options.md",
                        "docs/zh/introduction/concepts/config.md",
                        "docs/en/connectors/common-options/source-common-options.md",
                        "docs/en/connectors/common-options/sink-common-options.md",
                        "docs/en/transforms/common-options/common-options.md",
                        "docs/en/introduction/concepts/config.md",
                        "seatunnel-api/src/main/java/org/apache/seatunnel/api/options/ConnectorCommonOptions.java",
                        "seatunnel-e2e/seatunnel-connector-v2-e2e/connector-fake-e2e/src/test/resources/fake_to_assert_with_compatible_source_and_result_table_name.conf",
                        "seatunnel-e2e/seatunnel-connector-v2-e2e/connector-fake-e2e/src/test/java/org/apache/seatunnel/e2e/connector/fake/FakeIT.java",
                        "seatunnel-ci-tools/src/test/java/org/apache/seatunnel/file/AllFileSpecificationCheckTest.java");

        fileContents.forEach(
                (path, lines) -> {
                    if (path.contains("/changelog/")) {
                        return;
                    }
                    if (whiteList.contains(path.trim())) {
                        return;
                    }
                    for (int i = 0; i < lines.size(); i++) {
                        String line = lines.get(i);
                        if (line.contains("source_table_name")
                                || line.contains("result_table_name")) {
                            throw new RuntimeException(
                                    String.format(
                                            "File %s Line %d [%s] contains `source_table_name` or `result_table_name`, please use `plugin_input` and `plugin_output` instead.",
                                            path, i + 1, line));
                        }
                    }
                });
    }
}
