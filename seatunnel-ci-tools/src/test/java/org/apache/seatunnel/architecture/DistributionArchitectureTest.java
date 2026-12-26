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

import org.apache.seatunnel.utils.ArchitectureClasses;
import org.apache.seatunnel.utils.RootPom;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.w3c.dom.Document;
import org.w3c.dom.Node;
import org.w3c.dom.NodeList;

import javax.xml.xpath.XPath;
import javax.xml.xpath.XPathConstants;
import javax.xml.xpath.XPathFactory;

import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

/** Guards the driver dependency declarations in the distribution POM. */
@Tag("architecture")
class DistributionArchitectureTest {
    private static final String DEPENDENCIES =
            "(/project/dependencies/dependency | /project/profiles/profile/dependencies/dependency)";
    private static final String OPENGAUSS_DRIVER =
            "groupId='org.opengauss' and artifactId='opengauss-jdbc'";

    private Document pom;
    private XPath xpath;

    @BeforeEach
    void loadDistributionPom() throws Exception {
        pom = RootPom.read(ArchitectureClasses.repositoryRoot().resolve("seatunnel-dist/pom.xml"));
        xpath = XPathFactory.newInstance().newXPath();
    }

    /**
     * Requires the distribution to declare the openGauss CDC connector and exclude its unrelocated
     * JDBC driver from each declaration.
     *
     * @throws Exception if the distribution POM cannot be queried
     */
    @Test
    void cdcOpenGaussExcludesTheUnrelocatedDriver() throws Exception {
        NodeList dependencies =
                dependencies(
                        "groupId='org.apache.seatunnel' and artifactId='connector-cdc-opengauss'");
        assertTrue(
                dependencies.getLength() > 0,
                "The distribution must declare connector-cdc-opengauss");
        for (int index = 0; index < dependencies.getLength(); index++) {
            Node exclusion =
                    (Node)
                            xpath.evaluate(
                                    "exclusions/exclusion[" + OPENGAUSS_DRIVER + "]",
                                    dependencies.item(index),
                                    XPathConstants.NODE);
            assertNotNull(
                    exclusion, "connector-cdc-opengauss must exclude org.opengauss:opengauss-jdbc");
        }
    }

    /**
     * Requires each openGauss driver declaration to resolve to a relocated {@code -og} version,
     * including versions supplied by Maven properties.
     *
     * @throws Exception if the distribution POM cannot be queried
     */
    @Test
    void distributionDeclaresOnlyTheRelocatedOpenGaussDriver() throws Exception {
        NodeList dependencies = dependencies(OPENGAUSS_DRIVER);
        assertTrue(
                dependencies.getLength() > 0,
                "The distribution must declare the relocated openGauss driver");
        for (int index = 0; index < dependencies.getLength(); index++) {
            String version = version(dependencies.item(index));
            assertTrue(
                    version.endsWith("-og"),
                    "The distribution must use an -og driver version, got " + version);
        }
    }

    private NodeList dependencies(String coordinates) throws Exception {
        return (NodeList)
                xpath.evaluate(DEPENDENCIES + "[" + coordinates + "]", pom, XPathConstants.NODESET);
    }

    private String version(Node dependency) throws Exception {
        String version = xpath.evaluate("version", dependency).trim();
        if (version.startsWith("${") && version.endsWith("}")) {
            String property = "properties/" + version.substring(2, version.length() - 1);
            Node scope = dependency.getParentNode().getParentNode();
            String scoped = xpath.evaluate(property, scope).trim();
            return scoped.isEmpty() ? xpath.evaluate("/project/" + property, pom).trim() : scoped;
        }
        return version;
    }
}
