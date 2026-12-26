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
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.junit.jupiter.api.extension.ExtensionContext;
import org.junit.jupiter.api.extension.TestWatcher;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import com.github.javaparser.JavaParser;
import com.github.javaparser.ParseResult;
import com.github.javaparser.ast.CompilationUnit;
import com.github.javaparser.ast.body.BodyDeclaration;
import com.github.javaparser.ast.body.ClassOrInterfaceDeclaration;
import com.github.javaparser.ast.body.FieldDeclaration;
import com.github.javaparser.ast.expr.Expression;
import com.github.javaparser.ast.expr.UnaryExpr;
import com.github.javaparser.ast.type.ClassOrInterfaceType;
import com.github.javaparser.ast.type.Type;
import com.github.javaparser.resolution.declarations.ResolvedReferenceTypeDeclaration;
import com.github.javaparser.resolution.types.ResolvedReferenceType;
import com.github.javaparser.symbolsolver.JavaSymbolSolver;
import com.github.javaparser.symbolsolver.resolution.typesolvers.CombinedTypeSolver;
import com.github.javaparser.symbolsolver.resolution.typesolvers.JavaParserTypeSolver;
import com.github.javaparser.symbolsolver.resolution.typesolvers.ReflectionTypeSolver;

import java.io.File;
import java.io.IOException;
import java.nio.file.FileVisitOption;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.stream.Collectors;
import java.util.stream.Stream;

import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.junit.jupiter.api.Assertions.fail;

@ExtendWith(SerialVersionUIDCheckerTest.TestResultLogger.class)
@Tag("architecture")
public class SerialVersionUIDCheckerTest {
    private static final Logger LOG = LoggerFactory.getLogger(SerialVersionUIDCheckerTest.class);
    private static final String JAVA_FILE_EXTENSION = ".java";
    private static final String CONNECTOR_DIR = "seatunnel-connectors-v2";
    private static final String JAVA_PATH_FRAGMENT =
            "src" + File.separator + "main" + File.separator + "java";
    private static final String CONNECTOR_CDC_DIR =
            CONNECTOR_DIR + File.separator + "connector-cdc";
    private static final String CONNECTOR_JDBC_CONFIG_DIR =
            CONNECTOR_DIR
                    + File.separator
                    + "connector-jdbc"
                    + File.separator
                    + JAVA_PATH_FRAGMENT
                    + File.separator
                    + "org"
                    + File.separator
                    + "apache"
                    + File.separator
                    + "seatunnel"
                    + File.separator
                    + "connectors"
                    + File.separator
                    + "seatunnel"
                    + File.separator
                    + "jdbc"
                    + File.separator
                    + "config";
    private static final List<String> CHECKED_PATHS =
            Arrays.asList(
                    CONNECTOR_CDC_DIR,
                    CONNECTOR_JDBC_CONFIG_DIR,
                    "seatunnel-engine"
                            + File.separator
                            + "seatunnel-engine-core"
                            + File.separator
                            + JAVA_PATH_FRAGMENT
                            + File.separator
                            + "org"
                            + File.separator
                            + "apache"
                            + File.separator
                            + "seatunnel"
                            + File.separator
                            + "engine"
                            + File.separator
                            + "core"
                            + File.separator
                            + "job",
                    "seatunnel-engine"
                            + File.separator
                            + "seatunnel-engine-common"
                            + File.separator
                            + JAVA_PATH_FRAGMENT
                            + File.separator
                            + "org"
                            + File.separator
                            + "apache"
                            + File.separator
                            + "seatunnel"
                            + File.separator
                            + "engine"
                            + File.separator
                            + "common"
                            + File.separator
                            + "job");
    private static final JavaParser JAVA_PARSER;
    // Classes visited by the type-argument path, which only asserts that a serialVersionUID
    // field exists. Tracked separately from fullyValidatedClasses so that the governed-class
    // path (checkClassDeclaration) still runs its full "static final long, not -1L" validation
    // on these classes: sharing one set would let whichever path visits a class first (for
    // example JdbcSourceConfig, both a *Config class and a generic state argument of
    // IncrementalSource subclasses) short-circuit the other, and the visit order depends on
    // Files.walk, i.e. on the filesystem.
    private static final Set<String> existenceCheckedClasses = new HashSet<>();
    // Classes that went through the full declaration validation in checkClassDeclaration.
    // The existence-only path skips these because the full validation subsumes it.
    private static final Set<String> fullyValidatedClasses = new HashSet<>();
    private static final Map<String, ClassOrInterfaceDeclaration> classDeclarationMap =
            new HashMap<>();
    private static final Path SOURCE_ROOT_FRAGMENT = Paths.get("src", "main", "java");
    private static final String SOURCE_FQN = "org.apache.seatunnel.api.source.SeaTunnelSource";
    private static final String SINK_FQN = "org.apache.seatunnel.api.sink.SeaTunnelSink";
    private static final String SERIAL_VERSION_UID_FIELD = "serialVersionUID";

    static {
        CombinedTypeSolver typeSolver = new CombinedTypeSolver();
        typeSolver.add(new ReflectionTypeSolver());
        setupTypeSolver(typeSolver);
        JavaSymbolSolver symbolSolver = new JavaSymbolSolver(typeSolver);
        JAVA_PARSER = new JavaParser();
        JAVA_PARSER.getParserConfiguration().setSymbolResolver(symbolSolver);
    }

    /** Registers production source roots so the checker can resolve cross-module ancestors. */
    private static void setupTypeSolver(CombinedTypeSolver typeSolver) {
        try (Stream<Path> paths = Files.walk(Paths.get(".."), FileVisitOption.FOLLOW_LINKS)) {
            // Only real source roots can resolve symbols. Registering nested directories or
            // individual files creates thousands of solvers that never match anything and
            // slow every single symbol resolution down. Paths#get builds the fragment with
            // the platform separator, so this also works on Windows.
            paths.filter(Files::isDirectory)
                    .filter(path -> path.endsWith(SOURCE_ROOT_FRAGMENT))
                    .forEach(
                            path -> {
                                try {
                                    typeSolver.add(new JavaParserTypeSolver(path.toFile()));
                                } catch (Exception e) {
                                    // ignore
                                }
                            });
        } catch (IOException e) {
            LOG.error("Failed to setup type solver", e);
        }
    }

    /**
     * Fails when job, connector configuration or source and sink state classes violate the UID
     * rule.
     */
    @Test
    public void checkSerialVersionUID() {
        List<String> missingSerialVersionUID = new ArrayList<>();
        List<Path> classPaths = findClassPaths();
        LOG.info("Found {} class files to check", classPaths.size());

        // First, populate the classDeclarationMap with all classes
        for (Path path : classPaths) {
            populateClassDeclarationMap(path);
        }
        LOG.info("Populated class declaration map with {} classes", classDeclarationMap.size());

        // Then check each class path for serialVersionUID
        for (Path path : classPaths) {
            checkClassPath(path, missingSerialVersionUID);
        }

        LOG.info("Check completed. Checked {} class files.", classPaths.size());
        if (!missingSerialVersionUID.isEmpty()) {
            String errorMessage = generateErrorMessage(missingSerialVersionUID);
            LOG.error("Test failed: {}", errorMessage);
            fail(errorMessage);
        }
        LOG.info("All checked classes have correct serialVersionUID.");
    }

    /** Guards against accidentally excluding JDBC configuration sources from the scan. */
    @Test
    public void checkJdbcConfigPathIsCovered() {
        List<Path> classPaths = findClassPaths();

        assertTrue(
                classPaths.stream()
                        .anyMatch(
                                path ->
                                        path.endsWith(
                                                Paths.get(
                                                        "jdbc",
                                                        "config",
                                                        "JdbcConnectionConfig.java"))),
                "JDBC config classes should be covered by serialVersionUID checker.");
    }

    /** Selects production Java files from the engine and connector paths covered by this rule. */
    private List<Path> findClassPaths() {
        try (Stream<Path> paths = Files.walk(Paths.get(".."), FileVisitOption.FOLLOW_LINKS)) {
            return paths.filter(
                            path -> {
                                String pathString = path.toString();
                                return pathString.endsWith(JAVA_FILE_EXTENSION)
                                        && pathString.contains(JAVA_PATH_FRAGMENT)
                                        && CHECKED_PATHS.stream().anyMatch(pathString::contains);
                            })
                    .collect(Collectors.toList());
        } catch (IOException e) {
            throw new RuntimeException("Failed to walk through class directories", e);
        }
    }

    /** Populate the classDeclarationMap with all class declarations from the given path. */
    private void populateClassDeclarationMap(Path path) {
        try {
            ParseResult<CompilationUnit> parseResult =
                    JAVA_PARSER.parse(Files.newInputStream(path));
            parseResult
                    .getResult()
                    .ifPresent(
                            compilationUnit -> {
                                List<ClassOrInterfaceDeclaration> classes =
                                        compilationUnit.findAll(ClassOrInterfaceDeclaration.class);
                                for (ClassOrInterfaceDeclaration classDeclaration : classes) {
                                    String className =
                                            classDeclaration.getFullyQualifiedName().orElse("");
                                    if (!className.isEmpty()) {
                                        classDeclarationMap.put(className, classDeclaration);
                                    }
                                }
                            });
        } catch (IOException e) {
            LOG.warn("Could not parse file: {}", path, e);
        }
    }

    /**
     * Check classes that are serialized in job graphs and state restore paths. Source/sink generic
     * state remains checked, and concrete connector config/config-factory classes plus engine job
     * graph classes are checked directly.
     */
    private void checkClassPath(Path path, List<String> missingSerialVersionUID) {
        try {
            ParseResult<CompilationUnit> parseResult =
                    JAVA_PARSER.parse(Files.newInputStream(path));
            parseResult
                    .getResult()
                    .ifPresent(
                            compilationUnit -> {
                                List<ClassOrInterfaceDeclaration> classes =
                                        compilationUnit.findAll(ClassOrInterfaceDeclaration.class);
                                for (ClassOrInterfaceDeclaration classDeclaration : classes) {
                                    if (shouldCheckClass(path, classDeclaration)) {
                                        checkClassDeclaration(
                                                classDeclaration, missingSerialVersionUID);
                                    }
                                    if (implementsSeaTunnelSourceOrSink(classDeclaration)) {
                                        checkImplementedTypes(
                                                classDeclaration, missingSerialVersionUID);
                                    }
                                }
                            });
        } catch (IOException e) {
            LOG.warn("Could not parse file: {}", path, e);
        }
    }

    /**
     * Selects resolvable concrete serializable job and connector config classes for full
     * validation.
     */
    private boolean shouldCheckClass(Path path, ClassOrInterfaceDeclaration classDeclaration) {
        try {
            if (classDeclaration.isInterface()) {
                return false;
            }
            ResolvedReferenceTypeDeclaration typeDeclaration = classDeclaration.resolve();
            if (isAbstractClass(typeDeclaration) || !isSerializable(typeDeclaration)) {
                return false;
            }
            if (isEngineJobClass(path)) {
                return true;
            }
            return isConnectorConfigOrFactory(typeDeclaration);
        } catch (Exception e) {
            LOG.warn(
                    "Could not resolve class: {} in file: {}",
                    classDeclaration.getNameAsString(),
                    path,
                    e);
            return false;
        }
    }

    /** Recognizes engine core and common job sources, whose state may cross release boundaries. */
    private boolean isEngineJobClass(Path path) {
        String pathString = path.toString();
        return pathString.contains(
                        "seatunnel-engine"
                                + File.separator
                                + "seatunnel-engine-core"
                                + File.separator
                                + JAVA_PATH_FRAGMENT
                                + File.separator
                                + "org"
                                + File.separator
                                + "apache"
                                + File.separator
                                + "seatunnel"
                                + File.separator
                                + "engine"
                                + File.separator
                                + "core"
                                + File.separator
                                + "job")
                || pathString.contains(
                        "seatunnel-engine"
                                + File.separator
                                + "seatunnel-engine-common"
                                + File.separator
                                + JAVA_PATH_FRAGMENT
                                + File.separator
                                + "org"
                                + File.separator
                                + "apache"
                                + File.separator
                                + "seatunnel"
                                + File.separator
                                + "engine"
                                + File.separator
                                + "common"
                                + File.separator
                                + "job");
    }

    /** Recognizes config classes and factories by name or by their CDC config base type. */
    private boolean isConnectorConfigOrFactory(ResolvedReferenceTypeDeclaration typeDeclaration) {
        String className = typeDeclaration.getClassName();
        return className.endsWith("Config")
                || className.endsWith("ConfigFactory")
                || hasAncestor(
                        typeDeclaration,
                        "org.apache.seatunnel.connectors.cdc.base.config.SourceConfig")
                || hasAncestor(
                        typeDeclaration,
                        "org.apache.seatunnel.connectors.cdc.base.config.SourceConfig.Factory");
    }

    /** Recognizes sources and sinks through ancestors, with a direct check if resolution fails. */
    private boolean implementsSeaTunnelSourceOrSink(ClassOrInterfaceDeclaration classDeclaration) {
        try {
            // Resolve the full hierarchy instead of only the directly declared types: most
            // connectors implement SeaTunnelSource/SeaTunnelSink through an intermediate base
            // class such as IncrementalSource or HttpSource, which the direct check missed.
            return classDeclaration.resolve().getAllAncestors().stream()
                    .anyMatch(
                            ancestor -> {
                                String name = ancestor.getQualifiedName();
                                return SOURCE_FQN.equals(name) || SINK_FQN.equals(name);
                            });
        } catch (Exception e) {
            // Fall back to the direct-name check when the hierarchy cannot be resolved, for
            // example when an ancestor comes from a dependency that is not a source root.
            return matchesSeaTunnelSourceOrSinkDirectly(classDeclaration);
        }
    }

    /** Recognizes directly declared source and sink interfaces without resolving their types. */
    private boolean matchesSeaTunnelSourceOrSinkDirectly(
            ClassOrInterfaceDeclaration classDeclaration) {
        return classDeclaration.getImplementedTypes().stream()
                .anyMatch(
                        type -> {
                            String typeName = type.getNameAsString();
                            return typeName.equals("SeaTunnelSource")
                                    || typeName.equals("SeaTunnelSink");
                        });
    }

    /**
     * Checks generic class arguments on both the implemented interfaces and the extended base
     * types.
     */
    private void checkImplementedTypes(
            ClassOrInterfaceDeclaration classDeclaration, List<String> missingSerialVersionUID) {
        // The connector's state/config types can be bound on the implemented types
        // (implements SeaTunnelSource<...>) or on the extended ones
        // (extends IncrementalSource<...>), so both have to be inspected.
        Stream.concat(
                        classDeclaration.getImplementedTypes().stream(),
                        classDeclaration.getExtendedTypes().stream())
                .forEach(
                        type ->
                                type.getTypeArguments()
                                        .ifPresent(
                                                typeArgs -> {
                                                    for (Type typeArg : typeArgs) {
                                                        if (typeArg.isClassOrInterfaceType()) {
                                                            checkClassType(
                                                                    typeArg
                                                                            .asClassOrInterfaceType(),
                                                                    missingSerialVersionUID);
                                                        }
                                                    }
                                                }));
    }

    /** Checks UID presence once per concrete serializable type reached as a generic argument. */
    private void checkClassType(
            ClassOrInterfaceType classType, List<String> missingSerialVersionUID) {

        try {
            ResolvedReferenceType resolvedType = classType.resolve().asReferenceType();
            if (resolvedType == null) {
                return;
            }
            if (isSerializable(resolvedType)) {
                ResolvedReferenceTypeDeclaration typeDeclaration =
                        resolvedType.getTypeDeclaration().orElse(null);
                if (typeDeclaration == null) {
                    return;
                }
                String paramTypeName = typeDeclaration.getQualifiedName();
                if (!existenceCheckedClasses.contains(paramTypeName)
                        && !fullyValidatedClasses.contains(paramTypeName)) {
                    // Check if the class is abstract and return early if it is
                    if (isAbstractClass(typeDeclaration)) {
                        existenceCheckedClasses.add(paramTypeName);
                        return;
                    }

                    if (!hasSerialVersionUID(typeDeclaration)) {
                        missingSerialVersionUID.add(paramTypeName);
                        LOG.warn("Class {} is missing serialVersionUID field", paramTypeName);
                    }
                    existenceCheckedClasses.add(paramTypeName);
                }
            }
        } catch (Exception e) {
            LOG.warn("Could not resolve type: {} in file: {}", classType.getNameAsString(), e);
        }
    }

    /** Performs full UID declaration validation once per directly selected source class. */
    private void checkClassDeclaration(
            ClassOrInterfaceDeclaration classDeclaration, List<String> missingSerialVersionUID) {
        try {
            ResolvedReferenceTypeDeclaration typeDeclaration = classDeclaration.resolve();
            String className = typeDeclaration.getQualifiedName();
            if (!fullyValidatedClasses.contains(className)) {
                String problem = checkSerialVersionUIDDeclaration(classDeclaration);
                if (problem != null) {
                    missingSerialVersionUID.add(className + " - " + problem);
                    LOG.warn("Class {} has an invalid serialVersionUID: {}", className, problem);
                }
                fullyValidatedClasses.add(className);
            }
        } catch (Exception e) {
            LOG.warn(
                    "Could not check class declaration: {}", classDeclaration.getNameAsString(), e);
        }
    }

    /**
     * Validates the serialVersionUID field of the given declaration and returns a description of
     * the problem, or null when the field is valid. The field must exist, be declared as {@code
     * static final long}, and must not use the {@code -1L} sentinel value, matching what the
     * failure message of this checker has always been asking for.
     */
    private String checkSerialVersionUIDDeclaration(ClassOrInterfaceDeclaration classDeclaration) {
        Optional<FieldDeclaration> field =
                classDeclaration.getMembers().stream()
                        .filter(BodyDeclaration::isFieldDeclaration)
                        .map(BodyDeclaration::asFieldDeclaration)
                        .filter(
                                f ->
                                        f.getVariables().stream()
                                                .anyMatch(
                                                        v ->
                                                                SERIAL_VERSION_UID_FIELD.equals(
                                                                        v.getNameAsString())))
                        .findFirst();
        if (!field.isPresent()) {
            return "missing serialVersionUID field";
        }
        FieldDeclaration fieldDeclaration = field.get();
        if (!fieldDeclaration.isStatic()
                || !fieldDeclaration.isFinal()
                || fieldDeclaration.getVariables().size() != 1
                || !fieldDeclaration.getVariables().get(0).getType().asString().equals("long")) {
            return "serialVersionUID must be declared as `private static final long serialVersionUID`";
        }
        Long value =
                longLiteralValue(
                        fieldDeclaration.getVariables().get(0).getInitializer().orElse(null));
        if (value != null && value == -1L) {
            return "serialVersionUID must not be -1L, it must be a fixed value so that"
                    + " serialized job graphs and states stay compatible across releases";
        }
        return null;
    }

    /**
     * Returns the value of a plain long literal such as {@code 1L} or {@code -1L}, or null when the
     * initializer is missing or is not a plain literal.
     */
    private Long longLiteralValue(Expression expression) {
        if (expression == null) {
            return null;
        }
        boolean negated = false;
        Expression current = expression;
        if (current.isUnaryExpr()
                && current.asUnaryExpr().getOperator() == UnaryExpr.Operator.MINUS) {
            negated = true;
            current = current.asUnaryExpr().getExpression();
        }
        if (!current.isLiteralStringValueExpr()) {
            return null;
        }
        String literal = current.asLiteralStringValueExpr().getValue().replaceFirst("[lL]$", "");
        try {
            long value = Long.parseLong(literal);
            return negated ? -value : value;
        } catch (NumberFormatException e) {
            return null;
        }
    }

    /** Checks whether a resolved generic argument is Serializable or inherits that contract. */
    private boolean isSerializable(ResolvedReferenceType resolvedType) {
        return resolvedType.getQualifiedName().equals("java.io.Serializable")
                || resolvedType.getAllAncestors().stream()
                        .anyMatch(
                                ancestor ->
                                        ancestor.getQualifiedName().equals("java.io.Serializable"));
    }

    /** Checks the Serializable contract on a resolved class declaration. */
    private boolean isSerializable(ResolvedReferenceTypeDeclaration typeDeclaration) {
        return typeDeclaration.getQualifiedName().equals("java.io.Serializable")
                || hasAncestor(typeDeclaration, "java.io.Serializable");
    }

    /** Matches a fully qualified name anywhere in the resolved type hierarchy. */
    private boolean hasAncestor(
            ResolvedReferenceTypeDeclaration typeDeclaration, String ancestorClassName) {
        return typeDeclaration.getAllAncestors().stream()
                .anyMatch(ancestor -> ancestor.getQualifiedName().equals(ancestorClassName));
    }

    /** Checks for an explicitly declared UID field and allows interfaces without a UID. */
    private boolean hasSerialVersionUID(ResolvedReferenceTypeDeclaration typeDeclaration) {
        return typeDeclaration.isInterface()
                || typeDeclaration.getDeclaredFields().stream()
                        .anyMatch(field -> field.getName().equals("serialVersionUID"));
    }

    /** Checks abstractness from source and skips classes whose source cannot be inspected. */
    private boolean isAbstractClass(ResolvedReferenceTypeDeclaration typeDeclaration) {
        // Only check classes, not interfaces
        if (!typeDeclaration.isClass()) {
            return false;
        }

        String className = typeDeclaration.getQualifiedName();

        // First check if we have the class declaration in our map
        ClassOrInterfaceDeclaration classDeclaration = classDeclarationMap.get(className);
        if (classDeclaration != null) {
            // Directly check if the class is abstract using the declaration
            return classDeclaration.isAbstract();
        }

        // The map only holds declarations from the checked paths, so fall back to the AST of
        // the resolved declaration for classes anywhere else in the sources. Treat anything
        // we still cannot inspect (e.g. types resolved from reflection) as abstract: skipping
        // them is safe, while assuming they are concrete could produce false positives.
        return typeDeclaration
                .toAst()
                .map(
                        node ->
                                node instanceof ClassOrInterfaceDeclaration
                                        && ((ClassOrInterfaceDeclaration) node).isAbstract())
                .orElse(true);
    }

    /** Lists every UID failure and supplies an example of a valid declaration. */
    private String generateErrorMessage(List<String> missingSerialVersionUID) {
        StringBuilder errorMessage = new StringBuilder();
        errorMessage.append("=================================================================\n");
        errorMessage.append(
                "Test failed: The following classes have an invalid or missing serialVersionUID field\n");
        errorMessage.append("=================================================================\n");
        errorMessage
                .append("A total of ")
                .append(missingSerialVersionUID.size())
                .append(" Question:\n\n");

        for (int i = 0; i < missingSerialVersionUID.size(); i++) {
            errorMessage
                    .append(i + 1)
                    .append(". ")
                    .append(missingSerialVersionUID.get(i))
                    .append("\n");
        }

        errorMessage.append(
                "\n=================================================================\n");
        errorMessage.append(
                "Please add a serialVersionUID field to the above class and make sure its value is not -1L, for example:\n");
        errorMessage.append("private static final long serialVersionUID = 5967888460683065669L;\n");
        errorMessage.append("=================================================================\n");
        return errorMessage.toString();
    }

    public static class TestResultLogger implements TestWatcher {
        /** Logs the name of the successful checker test. */
        @Override
        public void testSuccessful(ExtensionContext context) {
            LOG.info("Test successful: {}", context.getDisplayName());
        }

        /** Logs the failing checker test and the reason reported by JUnit. */
        @Override
        public void testFailed(ExtensionContext context, Throwable cause) {
            LOG.error("Test failed: {}", context.getDisplayName(), cause);
        }
    }

    /** Clears the source declarations and both caches of checked classes. */
    @AfterAll
    public static void cleanup() {
        existenceCheckedClasses.clear();
        fullyValidatedClasses.clear();
        classDeclarationMap.clear();
    }
}
