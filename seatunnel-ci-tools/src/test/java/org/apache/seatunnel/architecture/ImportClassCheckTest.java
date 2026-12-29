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

package org.apache.seatunnel.architecture;

import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;

import com.github.javaparser.JavaParser;
import com.github.javaparser.ParseResult;
import com.github.javaparser.ast.CompilationUnit;
import com.github.javaparser.ast.ImportDeclaration;
import com.github.javaparser.ast.Node;
import com.github.javaparser.ast.expr.FieldAccessExpr;
import com.github.javaparser.ast.expr.NameExpr;
import com.github.javaparser.ast.type.ClassOrInterfaceType;
import lombok.extern.slf4j.Slf4j;

import java.io.BufferedReader;
import java.io.File;
import java.io.IOException;
import java.io.InputStream;
import java.nio.file.FileVisitOption;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.stream.Collectors;
import java.util.stream.Stream;

import static java.nio.file.StandardOpenOption.READ;

@Slf4j
@Tag("architecture")
public class ImportClassCheckTest {

    private static Map<String, List<ImportMetadata>> importsMap = new HashMap<>();
    private final String SEATUNNEL_SHADE_PREFIX = "org.apache.seatunnel.shade.";
    public static final boolean isWindows =
            System.getProperty("os.name").toLowerCase().startsWith("win");
    private static final String JAVA_FILE_EXTENSION = ".java";
    private static final String TARGET_PATH_FRAGMENT = File.separator + "target" + File.separator;
    private static final String PROTO_PATH_FRAGMENT = File.separator + "proto" + File.separator;
    private static final String PROTOBUF_GENERATED_MARKER = "@@protoc_insertion_point";
    private static final int GENERATED_SOURCE_SCAN_LINE_LIMIT = 200;
    private static final JavaParser JAVA_PARSER = new JavaParser();
    private static final Path REPOSITORY_ROOT = Paths.get("..");
    private static final Path API_MODULE = REPOSITORY_ROOT.resolve("seatunnel-api");
    private static final String CONFIG_UTIL_PACKAGE = "org.apache.seatunnel.api.configuration.util";
    private static final String EXPRESSION = CONFIG_UTIL_PACKAGE + ".Expression";
    private static final List<String> expressionReferences = new ArrayList<>();

    /** Indexes Java imports and their source locations once for all import rules. */
    @BeforeAll
    public static void beforeAll() {
        try (Stream<Path> paths = Files.walk(REPOSITORY_ROOT, FileVisitOption.FOLLOW_LINKS)) {
            paths.filter(ImportClassCheckTest::shouldScanJavaFile)
                    .forEach(
                            path -> {
                                try (InputStream inputStream = Files.newInputStream(path, READ)) {
                                    ParseResult<CompilationUnit> parseResult =
                                            JAVA_PARSER.parse(inputStream);
                                    Optional<CompilationUnit> result = parseResult.getResult();
                                    if (result.isPresent()) {
                                        indexImports(path, result.get());
                                    } else {
                                        log.error("Failed to parse Java file: " + path);
                                    }
                                } catch (IOException e) {
                                    log.error(
                                            "IOException occurred while processing file: " + path,
                                            e);
                                }
                            });
        } catch (IOException e) {
            throw new RuntimeException("Failed to walk through directory", e);
        }
    }

    /** Reuses the parsed source so the rule also covers tests and modules not compiled in CI. */
    private static void indexImports(Path path, CompilationUnit unit) {
        importsMap.put(
                path.toString(),
                unit.getImports().stream()
                        .map(ImportClassCheckTest::toImportMetadata)
                        .collect(Collectors.toList()));
        if (path.startsWith(API_MODULE)) {
            return;
        }
        Optional<Node> reference = findExpressionReference(unit);
        if (reference.isPresent()) {
            int line = reference.get().getBegin().map(position -> position.line).orElse(-1);
            expressionReferences.add(path + ":" + line);
        }
    }

    /** Finds the first import or direct reference to the legacy configuration type in a file. */
    private static Optional<Node> findExpressionReference(CompilationUnit unit) {
        boolean inScope =
                unit.getPackageDeclaration()
                        .map(pkg -> CONFIG_UTIL_PACKAGE.equals(pkg.getNameAsString()))
                        .orElse(false);
        boolean importsOtherExpression = false;
        for (ImportDeclaration declaration : unit.getImports()) {
            String name = declaration.getNameAsString();
            if (name.equals(EXPRESSION) || name.startsWith(EXPRESSION + ".")) {
                return Optional.of(declaration);
            }
            if (declaration.isAsterisk() && name.equals(CONFIG_UTIL_PACKAGE)) {
                inScope = true;
            } else if (!declaration.isAsterisk() && name.endsWith(".Expression")) {
                importsOtherExpression = true;
            }
        }
        boolean matchSimpleName = inScope && !importsOtherExpression;
        return unit.findFirst(Node.class, node -> isExpressionReference(node, matchSimpleName));
    }

    /** Matches type declarations and static calls even when the class name is fully qualified. */
    private static boolean isExpressionReference(Node node, boolean matchSimpleName) {
        if (node instanceof ClassOrInterfaceType) {
            ClassOrInterfaceType type = (ClassOrInterfaceType) node;
            return type.getNameAsString().equals("Expression")
                    && (type.getScope().isPresent()
                            ? EXPRESSION.equals(type.getNameWithScope())
                            : matchSimpleName);
        }
        if (node instanceof FieldAccessExpr) {
            FieldAccessExpr access = (FieldAccessExpr) node;
            return access.getNameAsString().equals("Expression")
                    && CONFIG_UTIL_PACKAGE.equals(access.getScope().toString());
        }
        return matchSimpleName
                && node instanceof NameExpr
                && ((NameExpr) node).getNameAsString().equals("Expression");
    }

    /** Keeps the deprecated compatibility wrapper inside seatunnel-api. */
    @Test
    public void expressionIsOnlyUsedInApiModule() {
        String message = "Use Condition instead of " + EXPRESSION + " outside seatunnel-api.\n";
        Assertions.assertTrue(
                expressionReferences.isEmpty(),
                () -> message + String.join("\n", expressionReferences));
    }

    /** Rejects unshaded Commons Lang 2 imports while leaving Lang 3 to its own rule. */
    @Test
    public void commonLang2Check() {
        // Both commons-lang2 (org.apache.commons.lang) and commons-lang3
        // (org.apache.commons.lang3) match the org.apache.commons.lang prefix, so lang3
        // imports must be excluded per import statement. Filtering whole files instead
        // would let a file that mixes lang2 and lang3 imports pass unnoticed.
        Map<String, List<String>> errorMap =
                checkImportClassPrefix(
                        Collections.singletonList("org.apache.commons.lang"),
                        Collections.singletonList("org.apache.commons.lang3"),
                        Collections.emptyList(),
                        Collections.emptyList());

        Assertions.assertEquals(
                0, errorMap.size(), shadeErrorMsg("org.apache.commons.lang", errorMap));
        log.info("check org.apache.commons.lang successfully");
    }

    /** Rejects imports of unshaded Guava types. */
    @Test
    public void guavaShadeCheck() {
        Map<String, List<String>> errorMap =
                checkImportClassPrefixWithAll(Collections.singletonList("com.google.common"));
        Assertions.assertEquals(0, errorMap.size(), shadeErrorMsg("guava", errorMap));
        log.info("check guava shade successfully");
    }

    /** Rejects unshaded Jackson imports outside the listed compatibility and connector packages. */
    @Test
    public void jacksonShadeCheck() {
        Map<String, List<String>> errorMap =
                checkImportClassPrefixWithExclude(
                        Collections.singletonList("com.fasterxml.jackson"),
                        Arrays.asList(
                                "org.apache.seatunnel.format.compatible.debezium.json",
                                "org.apache.seatunnel.format.compatible.kafka.connect.json",
                                "org.apache.seatunnel.connectors.druid.sink",
                                "org.apache.seatunnel.connectors.seatunnel.typesense.client"));
        Assertions.assertEquals(0, errorMap.size(), shadeErrorMsg("jackson", errorMap));
        log.info("check jackson shade successfully");
    }

    /** Rejects imports of unshaded Jetty types. */
    @Test
    public void jettyShadeCheck() {
        Map<String, List<String>> errorMap =
                checkImportClassPrefixWithAll(Collections.singletonList("org.eclipse.jetty"));
        Assertions.assertEquals(0, errorMap.size(), shadeErrorMsg("jetty", errorMap));
        log.info("check jetty shade successfully");
    }

    /** Rejects imports of unshaded HikariCP types. */
    @Test
    public void hikariShadeCheck() {
        Map<String, List<String>> errorMap =
                checkImportClassPrefixWithAll(Collections.singletonList("com.zaxxer.hikari"));
        Assertions.assertEquals(0, errorMap.size(), shadeErrorMsg("hikari", errorMap));
        log.info("check hikari shade successfully");
    }

    /** Rejects unshaded imports from Janino and its Commons Compiler API. */
    @Test
    public void janinoShadeCheck() {
        Map<String, List<String>> errorMap =
                checkImportClassPrefixWithAll(
                        Arrays.asList("org.codehaus.janino", "org.codehaus.commons"));
        Assertions.assertEquals(0, errorMap.size(), shadeErrorMsg("janino", errorMap));
        log.info("check janino shade successfully");
    }

    /** Rejects imports of unshaded Commons Lang 3 types. */
    @Test
    public void commonLang3Check() {
        Map<String, List<String>> errorMap =
                checkImportClassPrefixWithAll(
                        Collections.singletonList("org.apache.commons.lang3"));
        Assertions.assertEquals(0, errorMap.size(), shadeErrorMsg("commons.lang3", errorMap));
        log.info("check common lang3 shade successfully");
    }

    /** Requires engine sources outside engine E2E tests to use the engine CompletableFuture. */
    @Test
    public void javaUtilCompletableFutureCheck() {
        Map<String, List<String>> errorMap =
                checkImportClassPrefix(
                        Collections.singletonList("java.util.concurrent.CompletableFuture"),
                        Collections.singletonList("org.apache.seatunnel.engine"),
                        Collections.singletonList("org.apache.seatunnel.engine.e2e"));
        Assertions.assertEquals(
                0,
                errorMap.size(),
                errorMsg(
                        "Can not use java.util.concurrent.CompletableFuture, please use org.apache.seatunnel.engine.common.utils.concurrent.CompletableFuture instead.",
                        errorMap));
        log.info("check java concurrent CompletableFuture successfully");
    }

    /** Reports imports matching the forbidden prefixes across all indexed source files. */
    private Map<String, List<String>> checkImportClassPrefixWithAll(List<String> prefixList) {
        return checkImportClassPrefix(prefixList, Collections.emptyList(), Collections.emptyList());
    }

    /** Reports forbidden imports outside the excluded package paths. */
    private Map<String, List<String>> checkImportClassPrefixWithExclude(
            List<String> prefixList, List<String> packageWhiteList) {
        return checkImportClassPrefix(prefixList, Collections.emptyList(), packageWhiteList);
    }

    /** Reports forbidden imports only in the specified package paths. */
    private Map<String, List<String>> checkImportClassPrefixWithInclude(
            List<String> prefixList, List<String> packageCheckList) {
        return checkImportClassPrefix(prefixList, packageCheckList, Collections.emptyList());
    }

    /** Applies file-level package filters without per-import exemptions. */
    private Map<String, List<String>> checkImportClassPrefix(
            List<String> prefixList, List<String> packageCheckList, List<String> packageWhiteList) {
        return checkImportClassPrefix(
                prefixList, Collections.emptyList(), packageCheckList, packageWhiteList);
    }

    /** Filters source paths and reports matching imports that are not individually exempted. */
    private Map<String, List<String>> checkImportClassPrefix(
            List<String> prefixList,
            List<String> excludePrefixList,
            List<String> packageCheckList,
            List<String> packageWhiteList) {
        List<String> pathWhiteList =
                packageWhiteList.stream()
                        .map(whitePackage -> whitePackage.replace(".", isWindows ? "\\" : "/"))
                        .collect(Collectors.toList());
        List<String> pathCheckList =
                packageCheckList.stream()
                        .map(whitePackage -> whitePackage.replace(".", isWindows ? "\\" : "/"))
                        .collect(Collectors.toList());
        Map<String, List<String>> errorMap = new HashMap<>();
        importsMap.forEach(
                (clazzPath, imports) -> {
                    boolean match;
                    if (pathCheckList.isEmpty()) {
                        match = pathWhiteList.stream().noneMatch(clazzPath::contains);
                    } else {
                        match =
                                pathCheckList.stream().anyMatch(clazzPath::contains)
                                        && pathWhiteList.stream().noneMatch(clazzPath::contains);
                    }

                    if (match) {
                        List<String> collect =
                                imports.stream()
                                        .filter(
                                                importMetadata -> {
                                                    String importClz =
                                                            importMetadata.getClassName();
                                                    return prefixList.stream()
                                                                    .anyMatch(importClz::startsWith)
                                                            && excludePrefixList.stream()
                                                                    .noneMatch(
                                                                            importClz::startsWith);
                                                })
                                        .map(this::getImportClassLineNum)
                                        .collect(Collectors.toList());
                        if (!collect.isEmpty()) {
                            errorMap.put(clazzPath, collect);
                        }
                    }
                });
        return errorMap;
    }

    /** Explains the required shade prefix before listing the offending imports. */
    private String shadeErrorMsg(String checkType, Map<String, List<String>> errorMap) {
        String msg =
                String.format("%s shade is not up to code, need add prefix [", checkType)
                        + SEATUNNEL_SHADE_PREFIX
                        + "]. \n";
        return errorMsg(msg, errorMap);
    }

    /** Formats the rule message and groups the offending imports by source file. */
    private String errorMsg(String message, Map<String, List<String>> errorMap) {
        StringBuilder msg = new StringBuilder();
        msg.append(message).append("\n");
        errorMap.forEach(
                (key, value) -> {
                    msg.append(key).append("\n");
                    value.forEach(lineNum -> msg.append(lineNum).append("\n"));
                });
        return msg.toString();
    }

    /** Formats the imported name and its source line for the failure report. */
    private String getImportClassLineNum(ImportMetadata importMetadata) {
        return String.format(
                "%s  [%s]", importMetadata.getClassName(), importMetadata.getLineNum());
    }

    /** Captures the import name and end line, or minus one if no location is available. */
    private static ImportMetadata toImportMetadata(ImportDeclaration importDeclaration) {
        int lineNum = importDeclaration.getRange().map(range -> range.end.line).orElse(-1);
        return new ImportMetadata(importDeclaration.getName().asString(), lineNum);
    }

    /** Selects Java sources outside build outputs and generated Protobuf sources. */
    private static boolean shouldScanJavaFile(Path path) {
        if (!path.toString().endsWith(JAVA_FILE_EXTENSION)) {
            return false;
        }

        // Full unit-test jobs build many modules before this test runs. Excluding
        // target-generated Java sources keeps the import scan focused on checked-in
        // sources and avoids parsing build outputs repeatedly.
        if (path.toString().contains(TARGET_PATH_FRAGMENT)) {
            return false;
        }

        return !isGeneratedProtobufSource(path);
    }

    /** Recognizes protoc output by its insertion-point marker in the Protobuf source directory. */
    private static boolean isGeneratedProtobufSource(Path path) {
        if (!path.toString().contains(PROTO_PATH_FRAGMENT)) {
            return false;
        }

        try (BufferedReader reader = Files.newBufferedReader(path)) {
            for (int i = 0; i < GENERATED_SOURCE_SCAN_LINE_LIMIT; i++) {
                String line = reader.readLine();
                if (line == null) {
                    return false;
                }
                if (line.contains(PROTOBUF_GENERATED_MARKER)) {
                    return true;
                }
            }
        } catch (IOException e) {
            log.warn("Failed to inspect Java file marker before parsing: {}", path, e);
        }
        return false;
    }

    /** Releases the shared import index after the checks finish. */
    @AfterAll
    public static void cleanup() {
        importsMap.clear();
        expressionReferences.clear();
    }

    private static final class ImportMetadata {
        private final String className;
        private final int lineNum;

        /** Records the name for prefix checks and the location for diagnostics. */
        private ImportMetadata(String className, int lineNum) {
            this.className = className;
            this.lineNum = lineNum;
        }

        /** Returns the qualified import name used in prefix matching. */
        private String getClassName() {
            return className;
        }

        /** Returns the diagnostic line number, or minus one when unavailable. */
        private int getLineNum() {
            return lineNum;
        }
    }
}
