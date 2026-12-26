#  Licensed to the Apache Software Foundation (ASF) under one or more
#  contributor license agreements.  See the NOTICE file distributed with
#  this work for additional information regarding copyright ownership.
#  The ASF licenses this file to You under the Apache License, Version 2.0
#  (the "License"); you may not use this file except in compliance with
#  the License.  You may obtain a copy of the License at
#
#     http://www.apache.org/licenses/LICENSE-2.0
#
#  Unless required by applicable law or agreed to in writing, software
#  distributed under the License is distributed on an "AS IS" BASIS,
#  WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
#  See the License for the specific language governing permissions and
#  limitations under the License.

"""Check which files and connectors the SeaTunnel distributions include."""

from fnmatch import fnmatchcase
from pathlib import Path
import unittest
import xml.etree.ElementTree as ET

from check_connector_registration import (
    SEATUNNEL_GROUP,
    assembly_connector_jars,
    build_dist_registered,
    find_all_connector_modules,
)

REPO_ROOT = Path(__file__).resolve().parents[2]
ASSEMBLY_ROOT = REPO_ROOT / "seatunnel-dist/src/main/assembly"
CONNECTOR = "connector-example"


class DistributionMetadataTest(unittest.TestCase):
    """Check file routing in the actual assembly descriptors without building distributions."""

    @staticmethod
    def read_descriptor(descriptor):
        """Read an assembly descriptor and return its namespace for XPath queries."""
        root = ET.parse(descriptor).getroot()
        namespace = root.tag.split("}", 1)[0].lstrip("{")
        return root, {"a": namespace}

    def test_binary_distributions_include_installer_config_and_runtime_mapping(self):
        """Verify both binary assembly descriptors ship the installer list and discovery mappings."""
        for suffix in ("-ci", ""):
            descriptor = ASSEMBLY_ROOT / f"assembly-seatunnel-bin{suffix}.xml"
            with self.subTest(descriptor=descriptor.name):
                root, namespace = self.read_descriptor(descriptor)
                files = root.findall("a:files/a:file", namespace)
                self.assertTrue(any(
                    file.findtext("a:source", namespaces=namespace) == "../plugin-mapping.properties"
                    and file.findtext("a:outputDirectory", "", namespace).strip("/") == "connectors"
                    and file.findtext("a:destName", "plugin-mapping.properties", namespace)
                    == "plugin-mapping.properties"
                    for file in files
                ), f"{descriptor.name} must ship connectors/plugin-mapping.properties")
                file_sets = root.findall("a:fileSets/a:fileSet", namespace)
                self.assertTrue(any(
                    file_set.findtext("a:directory", namespaces=namespace) == "../"
                    and file_set.findtext("a:outputDirectory", ".", namespace) in (".", "/")
                    and self.selects_file(file_set, "config/plugin_config", namespace)
                    for file_set in file_sets
                ), f"{descriptor.name} must ship config/plugin_config")

    def test_ci_assembly_routes_registered_connector_jars(self):
        """Verify all expected CI connector JARs are routed to the connectors directory."""
        descriptor = ASSEMBLY_ROOT / "assembly-seatunnel-bin-ci.xml"
        declared_jars = build_dist_registered(
            REPO_ROOT / "seatunnel-dist/pom.xml", profiles=("seatunnel",)
        )
        expected_jars = set(find_all_connector_modules(REPO_ROOT / "seatunnel-connectors-v2"))
        self.assertTrue(expected_jars, "No deployable connector modules found")
        root, _ = self.read_descriptor(descriptor)
        missing = expected_jars - assembly_connector_jars(root, declared_jars)
        self.assertFalse(
            missing, f"{descriptor.name} would omit connector JARs: {', '.join(sorted(missing))}"
        )

    def test_base_wildcard_exclusion_would_omit_http_spi(self):
        """Verify a blanket base-pattern exclusion would drop the HTTP SPI connector."""
        # PR #2818 removed this exclusion because connector-http-base is not just a utility JAR.
        root = ET.fromstring(f"""
            <assembly>
                <dependencySets>
                    <dependencySet>
                        <outputDirectory>/connectors</outputDirectory>
                        <scope>provided</scope>
                        <includes><include>{SEATUNNEL_GROUP}:connector-*:jar</include></includes>
                        <excludes><exclude>{SEATUNNEL_GROUP}:connector-*-base</exclude></excludes>
                    </dependencySet>
                </dependencySets>
            </assembly>
        """)
        self.assertEqual({CONNECTOR}, assembly_connector_jars(root, {"connector-http-base", CONNECTOR}))

    @staticmethod
    def selects_file(file_set, path, namespace):
        """Check whether the file set's include and exclude patterns select the path."""
        includes = file_set.findall("a:includes/a:include", namespace)
        excludes = file_set.findall("a:excludes/a:exclude", namespace)
        return (
            (not includes or any(fnmatchcase(path, pattern.text) for pattern in includes))
            and not any(fnmatchcase(path, pattern.text) for pattern in excludes)
        )

    def test_source_distribution_keeps_zip_test_fixtures(self):
        """Verify the source assembly allows test ZIP fixtures and excludes generated outputs."""
        # PR #13098 restored test ZIP fixtures without reopening binary archive inclusion.
        descriptor = ASSEMBLY_ROOT / "assembly-seatunnel-src.xml"
        root, namespace = self.read_descriptor(descriptor)
        file_sets = root.findall("a:fileSets/a:fileSet[a:directory='../']", namespace)
        self.assertTrue(any(
            file_set.find(
                "a:includes/a:include[.='**/src/test/resources/**/*.zip']", namespace
            ) is not None
            and {"**/target/**", "**/node_modules/**"} <= {
                exclude.text for exclude in file_set.findall("a:excludes/a:exclude", namespace)
            }
            for file_set in file_sets
        ), "The source release must include ZIP test fixtures but not generated fixtures")
        self.assertTrue(any(
            file_set.find("a:includes/a:include[.='**/*']", namespace) is not None
            and {"**/*.zip", "**/.flattened-pom.xml", "**/node_modules/**"} <= {
                exclude.text for exclude in file_set.findall("a:excludes/a:exclude", namespace)
            }
            for file_set in file_sets
        ), "The source release must exclude generated archives, Maven and frontend files")
