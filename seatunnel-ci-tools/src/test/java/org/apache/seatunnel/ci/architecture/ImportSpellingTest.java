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

package org.apache.seatunnel.ci.architecture;

import org.junit.jupiter.api.Test;

import com.github.javaparser.JavaParser;
import com.github.javaparser.ParserConfiguration;
import com.github.javaparser.ast.CompilationUnit;
import com.github.javaparser.ast.ImportDeclaration;

import java.io.File;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.util.ArrayList;
import java.util.List;
import java.util.regex.Matcher;
import java.util.regex.Pattern;
import java.util.stream.Collectors;
import java.util.stream.Stream;

import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Checks written imports whose origin javac erases, e.g. an inlined constant or an inherited
 * future.
 */
class ImportSpellingTest {
    private static final String JDK_FUTURE = "java.util.concurrent.CompletableFuture";
    private static final Pattern IMPORT = Pattern.compile("\\bimport\\s+(?:static\\s+)?([\\w.$]+)");

    private static boolean usesRestrictedImport(String text) {
        Matcher imports = IMPORT.matcher(text);
        while (imports.find()) {
            String target = imports.group(1);
            if (LibraryDependencyRules.forbiddenLibrary("", target) || isJdkFuture(target)) {
                return true;
            }
        }
        return false;
    }

    private static boolean isJdkFuture(String target) {
        return target.equals(JDK_FUTURE) || target.startsWith(JDK_FUTURE + ".");
    }

    @Test
    void importsUseThePublishedNames() throws IOException {
        JavaParser parser =
                new JavaParser(
                        new ParserConfiguration()
                                .setLanguageLevel(ParserConfiguration.LanguageLevel.BLEEDING_EDGE));
        List<String> violations = new ArrayList<>();
        try (Stream<Path> paths = Files.walk(Paths.get(".."))) {
            List<Path> sources =
                    paths.filter(path -> path.toString().endsWith(".java"))
                            .filter(
                                    path ->
                                            !path.toString()
                                                    .contains(
                                                            File.separator
                                                                    + "target"
                                                                    + File.separator))
                            .collect(Collectors.toList());
            for (Path source : sources) {
                checkImports(source, parser, violations);
            }
        }
        assertTrue(violations.isEmpty(), () -> String.join("\n", violations));
    }

    private static void checkImports(Path source, JavaParser parser, List<String> violations)
            throws IOException {
        String text = new String(Files.readAllBytes(source), StandardCharsets.UTF_8);
        if (!usesRestrictedImport(text) || ReactorClasses.generatedProtobuf(source)) {
            return;
        }
        CompilationUnit unit =
                parser.parse(text)
                        .getResult()
                        .orElseThrow(
                                () -> new AssertionError("Cannot inspect imports in " + source));
        String pkg = unit.getPackageDeclaration().map(p -> p.getNameAsString()).orElse("");
        boolean engine =
                inPackage(pkg, "org.apache.seatunnel.engine")
                        && !inPackage(pkg, "org.apache.seatunnel.engine.e2e");
        for (ImportDeclaration declaration : unit.getImports()) {
            String target = declaration.getNameAsString();
            if (LibraryDependencyRules.forbiddenLibrary(pkg, target)
                    || (engine && isJdkFuture(target))) {
                violations.add(
                        source + ":" + declaration.getBegin().get().line + " imports " + target);
            }
        }
    }

    private static boolean inPackage(String name, String pkg) {
        return name.equals(pkg) || name.startsWith(pkg + ".");
    }
}
