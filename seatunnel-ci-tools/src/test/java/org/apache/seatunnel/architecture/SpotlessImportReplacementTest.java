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

import org.apache.seatunnel.utils.RootPom;

import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.w3c.dom.Node;
import org.w3c.dom.NodeList;

import lombok.extern.slf4j.Slf4j;

import javax.xml.xpath.XPath;
import javax.xml.xpath.XPathConstants;
import javax.xml.xpath.XPathFactory;

import java.util.ArrayList;
import java.util.List;
import java.util.function.UnaryOperator;
import java.util.regex.Pattern;

@Slf4j
@Tag("architecture")
public class SpotlessImportReplacementTest {

    private static List<UnaryOperator<String>> replacements;

    /** Loads and validates the actual Spotless Java replacement patterns from the root POM. */
    @BeforeAll
    static void loadSpotlessReplacements() throws Exception {
        XPath xpath = XPathFactory.newInstance().newXPath();
        NodeList rules =
                (NodeList)
                        xpath.evaluate(
                                "/project/build/plugins/plugin[artifactId='spotless-maven-plugin']"
                                        + "/configuration/java/replaceRegex",
                                RootPom.read(),
                                XPathConstants.NODESET);
        Assertions.assertTrue(
                rules.getLength() > 0, "No Spotless Java replacement rules in pom.xml");

        replacements = new ArrayList<>();
        for (int i = 0; i < rules.getLength(); i++) {
            Node rule = rules.item(i);
            String search = xpath.evaluate("searchRegex", rule);
            Assertions.assertFalse(
                    search.isEmpty(), () -> "Missing searchRegex in " + rule.getTextContent());
            Pattern pattern = Pattern.compile(search);
            String replacement = xpath.evaluate("replacement", rule);
            replacements.add(input -> pattern.matcher(input).replaceAll(replacement));
        }
    }

    /** Applies configured replacements in declaration order to match Spotless processing. */
    private static String applyConfiguredReplacements(String input) {
        String result = input;
        for (UnaryOperator<String> replacement : replacements) {
            result = replacement.apply(result);
        }
        return result;
    }

    /** Verifies both regular and static Guava imports are rewritten to the shaded package. */
    @Test
    public void testGuavaImportReplacement() {
        // Test regular import
        String input = "import com.google.common.collect.Lists;\n";
        String expected = "import org.apache.seatunnel.shade.com.google.common.collect.Lists;\n";
        String result = applyConfiguredReplacements(input);
        Assertions.assertEquals(expected, result);

        // Test static import
        String staticInput = "import static com.google.common.base.Preconditions.checkNotNull;\n";
        String staticExpected =
                "import static org.apache.seatunnel.shade.com.google.common.base.Preconditions.checkNotNull;\n";
        String staticResult = applyConfiguredReplacements(staticInput);
        Assertions.assertEquals(staticExpected, staticResult);

        log.info("Guava import replacement test passed");
    }

    /** Verifies both regular and static Jetty imports are rewritten to the shaded package. */
    @Test
    public void testJettyImportReplacement() {
        // Test regular import
        String input = "import org.eclipse.jetty.server.Server;\n";
        String expected = "import org.apache.seatunnel.shade.org.eclipse.jetty.server.Server;\n";
        String result = applyConfiguredReplacements(input);
        Assertions.assertEquals(expected, result);

        // Test static import
        String staticInput = "import static org.eclipse.jetty.http.HttpStatus.OK_200;\n";
        String staticExpected =
                "import static org.apache.seatunnel.shade.org.eclipse.jetty.http.HttpStatus.OK_200;\n";
        String staticResult = applyConfiguredReplacements(staticInput);
        Assertions.assertEquals(staticExpected, staticResult);

        log.info("Jetty import replacement test passed");
    }

    /** Verifies both regular and static HikariCP imports are rewritten to the shaded package. */
    @Test
    public void testHikariImportReplacement() {
        // Test regular import
        String input = "import com.zaxxer.hikari.HikariDataSource;\n";
        String expected = "import org.apache.seatunnel.shade.com.zaxxer.hikari.HikariDataSource;\n";
        String result = applyConfiguredReplacements(input);
        Assertions.assertEquals(expected, result);

        // Test static import
        String staticInput = "import static com.zaxxer.hikari.HikariConfig.MINIMUM_IDLE;\n";
        String staticExpected =
                "import static org.apache.seatunnel.shade.com.zaxxer.hikari.HikariConfig.MINIMUM_IDLE;\n";
        String staticResult = applyConfiguredReplacements(staticInput);
        Assertions.assertEquals(staticExpected, staticResult);

        log.info("Hikari import replacement test passed");
    }

    /**
     * Verifies Janino and Commons Compiler imports are rewritten, including static Janino imports.
     */
    @Test
    public void testJaninoImportReplacement() {
        // Test janino import
        String janinoInput = "import org.codehaus.janino.ExpressionEvaluator;\n";
        String janinoExpected =
                "import org.apache.seatunnel.shade.org.codehaus.janino.ExpressionEvaluator;\n";
        String janinoResult = applyConfiguredReplacements(janinoInput);
        Assertions.assertEquals(janinoExpected, janinoResult);

        // Test commons import
        String commonsInput = "import org.codehaus.commons.compiler.CompileException;\n";
        String commonsExpected =
                "import org.apache.seatunnel.shade.org.codehaus.commons.compiler.CompileException;\n";
        String commonsResult = applyConfiguredReplacements(commonsInput);
        Assertions.assertEquals(commonsExpected, commonsResult);

        // Test static janino import
        String staticInput = "import static org.codehaus.janino.Scanner.KEYWORD;\n";
        String staticExpected =
                "import static org.apache.seatunnel.shade.org.codehaus.janino.Scanner.KEYWORD;\n";
        String staticResult = applyConfiguredReplacements(staticInput);
        Assertions.assertEquals(staticExpected, staticResult);

        log.info("Janino import replacement test passed");
    }

    /** Compares the rewrite of each fixture import with its expected shaded form. */
    @ParameterizedTest
    @CsvSource({
        "import com.google.common.collect.Lists;, import org.apache.seatunnel.shade.com.google.common.collect.Lists;",
        "import static com.google.common.base.Preconditions.checkNotNull;, import static org.apache.seatunnel.shade.com.google.common.base.Preconditions.checkNotNull;",
        "import org.eclipse.jetty.server.Server;, import org.apache.seatunnel.shade.org.eclipse.jetty.server.Server;",
        "import static org.eclipse.jetty.http.HttpStatus.OK_200;, import static org.apache.seatunnel.shade.org.eclipse.jetty.http.HttpStatus.OK_200;",
        "import com.zaxxer.hikari.HikariDataSource;, import org.apache.seatunnel.shade.com.zaxxer.hikari.HikariDataSource;",
        "import static com.zaxxer.hikari.HikariConfig.MINIMUM_IDLE;, import static org.apache.seatunnel.shade.com.zaxxer.hikari.HikariConfig.MINIMUM_IDLE;",
        "import org.codehaus.janino.ExpressionEvaluator;, import org.apache.seatunnel.shade.org.codehaus.janino.ExpressionEvaluator;",
        "import org.codehaus.commons.compiler.CompileException;, import org.apache.seatunnel.shade.org.codehaus.commons.compiler.CompileException;"
    })
    public void testAllImportReplacements(String input, String expected) {
        String result = applyConfiguredReplacements(input + "\n").trim();

        Assertions.assertEquals(expected, result);
    }

    /** Verifies applying the replacements to already shaded imports leaves them unchanged. */
    @Test
    public void testNoReplacementForAlreadyShadedImports() {
        // Test that already shaded imports are not modified
        String[] shadedImports = {
            "import org.apache.seatunnel.shade.com.google.common.collect.Lists;",
            "import org.apache.seatunnel.shade.org.eclipse.jetty.server.Server;",
            "import org.apache.seatunnel.shade.com.zaxxer.hikari.HikariDataSource;",
            "import org.apache.seatunnel.shade.org.codehaus.janino.ExpressionEvaluator;"
        };

        for (String shadedImport : shadedImports) {
            String input = shadedImport + "\n";
            String result = applyConfiguredReplacements(input);

            Assertions.assertEquals(
                    input, result, "Already shaded import should not be modified: " + shadedImport);
        }

        log.info("No replacement for already shaded imports test passed");
    }
}
