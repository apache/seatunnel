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

"""Regression checks for connector registration and release descriptors."""

from fnmatch import fnmatchcase
from pathlib import Path
import subprocess
import sys
import tempfile
import unittest
import xml.etree.ElementTree as ET

from check_connector_registration import (
    EXCLUDED_FROM_ALL,
    POM_NAMESPACE,
    SEATUNNEL_GROUP,
    assembly_connector_jars,
    build_dist_registered,
)

REPO_ROOT = Path(__file__).resolve().parents[2]
ASSEMBLY_ROOT = REPO_ROOT / "seatunnel-dist/src/main/assembly"
CONNECTOR = "connector-example"


class ConnectorRegistrationTest(unittest.TestCase):
    """Exercise the full registration check without modifying production metadata."""

    def setUp(self):
        """Create an isolated checkout fixture with one fully registered connector."""
        temp = tempfile.TemporaryDirectory()
        self.addCleanup(temp.cleanup)
        self.root = Path(temp.name)
        script = Path("tools/architecture/check_connector_registration.py")
        self.script = self.root / script
        self.write(script, (REPO_ROOT / script).read_text(encoding="utf-8"))
        self.write("seatunnel-connectors-v2/pom.xml", self.pom(
            f"<modules><module>{CONNECTOR}</module></modules>"
        ))
        self.write(f"seatunnel-connectors-v2/{CONNECTOR}/pom.xml", self.pom(
            f"<artifactId>{CONNECTOR}</artifactId>"
        ))
        (self.root / f"seatunnel-connectors-v2/{CONNECTOR}/src").mkdir()
        self.dependency = (
            "<dependency><groupId>org.apache.seatunnel</groupId>"
            f"<artifactId>{CONNECTOR}</artifactId><scope>provided</scope></dependency>"
        )
        self.write("seatunnel-dist/pom.xml", self.pom(
            f"<dependencies>{self.dependency}</dependencies>"
        ))
        self.write("plugin-mapping.properties", f"seatunnel.source.Example = {CONNECTOR}\n")
        self.write("config/plugin_config", f"--connectors-v2--\n{CONNECTOR}\n")

    def write(self, path, content):
        """Write fixture content to a path relative to the temporary checkout."""
        file = self.root / path
        file.parent.mkdir(parents=True, exist_ok=True)
        file.write_text(content, encoding="utf-8")

    @staticmethod
    def pom(content):
        """Wrap the fixture elements in a Maven project with its normal namespace."""
        return f'<project xmlns="{POM_NAMESPACE}">{content}</project>'

    def check_registration(self):
        """Run the real checker in full-scan mode against the fixture."""
        return subprocess.run(
            [sys.executable, self.script, "--base-ref", ""], capture_output=True, text=True
        )

    def expect_failure(self, message):
        """Require a nonzero registration result with the expected reason."""
        result = self.check_registration()
        self.assertEqual(1, result.returncode, result.stdout + result.stderr)
        self.assertIn(message, result.stdout + result.stderr)

    def test_complete_registration_passes(self):
        """Verify a connector with every required declaration passes the full scan."""
        result = self.check_registration()
        self.assertEqual(0, result.returncode, result.stdout + result.stderr)
        self.assertIn("All 1 connector module(s)", result.stdout)

    def test_maven_projects_include_nested_and_utility_modules_but_not_build_outputs(self):
        """Verify reactor selection keeps nested and utility projects but ignores build outputs."""
        connectors_dir = "seatunnel-connectors-v2"
        expected = [
            f"{connectors_dir}/connector-common",
            f"{connectors_dir}/connector-family/{CONNECTOR}",
        ]
        ignored = f"{connectors_dir}/{CONNECTOR}/target/generated"
        for project in [*expected, ignored]:
            self.write(f"{project}/pom.xml", self.pom(""))
            (self.root / project / "src/main/java").mkdir(parents=True)
        result = subprocess.run(
            [sys.executable, self.script, "--maven-projects"], capture_output=True, text=True
        )
        self.assertEqual(0, result.returncode, result.stdout + result.stderr)
        self.assertEqual(expected, result.stdout.strip().split(","))

    def test_multiline_artifact_id_is_still_checked(self):
        """Verify whitespace in the POM artifact ID cannot hide a missing installer entry."""
        self.write(f"seatunnel-connectors-v2/{CONNECTOR}/pom.xml", (
            f"<project><artifactId>\n  {CONNECTOR}\n</artifactId></project>"
        ))
        self.write("config/plugin_config", "--connectors-v2--\n")
        self.expect_failure("config/plugin_config (missing")

    def test_commented_entries_do_not_register_a_connector(self):
        """Verify commented-out entries cannot satisfy any registration requirement."""
        self.write("seatunnel-connectors-v2/pom.xml", self.pom(
            f"<modules><!-- <module>{CONNECTOR}</module> --></modules>"
        ))
        self.write("seatunnel-dist/pom.xml", self.pom(
            f"<dependencies><!-- {self.dependency} --></dependencies>"
        ))
        self.write("plugin-mapping.properties", f"# seatunnel.source.Example = {CONNECTOR}\n")
        self.write("config/plugin_config", f"--connectors-v2--\n#{CONNECTOR}\n")
        result = self.check_registration()
        self.assertEqual(1, result.returncode, result.stdout + result.stderr)
        for expected in ("parent pom.xml (missing", "seatunnel-dist/pom.xml (missing",
                         "plugin-mapping.properties (missing", "config/plugin_config (missing"):
            self.assertIn(expected, result.stdout)

    def test_nested_connector_missing_only_dist_declaration_is_rejected(self):
        """Verify a nested connector missing only its dist dependency gets one targeted error."""
        # PR #6818 fixed the missing standalone distribution dependency for Oracle CDC.
        family = self.root / "seatunnel-connectors-v2/connector-family"
        family.mkdir()
        connector = self.root / "seatunnel-connectors-v2" / CONNECTOR
        connector.rename(family / CONNECTOR)
        self.write("seatunnel-connectors-v2/pom.xml", self.pom(
            "<modules><module>connector-family</module></modules>"
        ))
        self.write("seatunnel-connectors-v2/connector-family/pom.xml", self.pom(
            f"<artifactId>connector-family</artifactId><modules><module>{CONNECTOR}</module></modules>"
        ))
        self.write("seatunnel-dist/pom.xml", self.pom(""))

        result = self.check_registration()
        self.assertEqual(1, result.returncode, result.stdout + result.stderr)
        errors = [
            line.strip() for line in result.stdout.splitlines() if line.startswith("    ERROR:")
        ]
        self.assertEqual(1, len(errors), result.stdout)
        self.assertIn(f"  {CONNECTOR}:", result.stdout)
        self.assertIn("seatunnel-dist/pom.xml (missing", errors[0])

    def test_wrong_scope_type_or_classifier_cannot_register_the_connector(self):
        """Verify only a provided main connector JAR qualifies as a dist declaration."""
        wrong_dependencies = (
            self.dependency.replace("<scope>provided</scope>", "<scope>compile</scope>"),
            self.dependency.replace("</dependency>", "<type>pom</type></dependency>"),
            self.dependency.replace("</dependency>", "<classifier>tests</classifier></dependency>"),
        )
        for dependency in wrong_dependencies:
            with self.subTest(dependency=dependency):
                self.write(
                    "seatunnel-dist/pom.xml", self.pom(f"<dependencies>{dependency}</dependencies>")
                )
                self.expect_failure("seatunnel-dist/pom.xml (missing")

    def test_duplicate_connector_dependency_in_one_profile_is_rejected(self):
        """Verify explicit and implicit JAR types cannot mask a duplicate declaration."""
        # PR #9458 removed a duplicate connector in the seatunnel profile.
        explicit_jar = self.dependency.replace("</dependency>", "<type>jar</type></dependency>")
        self.write("seatunnel-dist/pom.xml", self.pom(
            "<profiles><profile><id>seatunnel</id><dependencies>"
            f"{self.dependency}{explicit_jar}"
            "</dependencies></profile></profiles>"
        ))
        self.expect_failure(
            f"(seatunnel): duplicate connector dependency {SEATUNNEL_GROUP}:{CONNECTOR}:jar"
        )

    def test_dependency_management_does_not_package_a_connector(self):
        """Verify dependency management alone does not declare a connector for packaging."""
        self.write("seatunnel-dist/pom.xml", self.pom(
            f"<dependencyManagement><dependencies>{self.dependency}</dependencies>"
            "</dependencyManagement>"
        ))
        self.expect_failure("seatunnel-dist/pom.xml (missing")

    def test_release_profile_can_register_a_connector(self):
        """Verify a release-only dist dependency counts if the connector can be installed."""
        self.write("seatunnel-dist/pom.xml", self.pom(
            f"<profiles><profile><id>release</id><dependencies>{self.dependency}</dependencies>"
            "</profile></profiles>"
        ))
        self.assertEqual(0, self.check_registration().returncode)

    def configure_release_binary(self, *, release="", ci="", common="", excludes=""):
        """Write independent profile fixtures without an installer fallback.

        The check passes only if the release both declares the connector and
        routes its JAR to the binary, not if it is declared for CI alone.
        """
        descriptor = "src/main/assembly/fixture-bin.xml"
        self.write("seatunnel-dist/pom.xml", self.pom(f"""
            <dependencies>{common}</dependencies>
            <profiles>
                <profile><id>seatunnel</id><dependencies>{ci}</dependencies></profile>
                <profile>
                    <id>release</id>
                    <dependencies>{release}</dependencies>
                    <build><plugins><plugin>
                        <artifactId>maven-assembly-plugin</artifactId>
                        <executions><execution>
                            <id>bin</id>
                            <configuration><descriptors>
                                <descriptor>{descriptor}</descriptor>
                            </descriptors></configuration>
                        </execution></executions>
                    </plugin></plugins></build>
                </profile>
            </profiles>
        """))
        self.write(f"seatunnel-dist/{descriptor}", f"""
            <assembly xmlns="http://maven.apache.org/plugins/maven-assembly-plugin/assembly/1.1.0">
                <dependencySets><dependencySet>
                    <outputDirectory>/connectors</outputDirectory>
                    <scope>provided</scope>
                    <includes><include>{SEATUNNEL_GROUP}:connector-*:jar</include></includes>
                    <excludes>{excludes}</excludes>
                </dependencySet></dependencySets>
            </assembly>
        """)
        self.write("config/plugin_config", "--connectors-v2--\n")

    def test_connector_shipped_in_release_does_not_need_installer_entry(self):
        """Verify a connector bundled by the release needs no separate installer entry."""
        self.configure_release_binary(release=self.dependency)
        result = self.check_registration()
        self.assertEqual(0, result.returncode, result.stdout + result.stderr)

    def test_connector_declared_only_for_ci_needs_installer_entry(self):
        """Verify a CI-only dependency does not allow omission from the installer list."""
        self.configure_release_binary(ci=self.dependency)
        self.expect_failure("config/plugin_config (missing")

    def test_connector_excluded_from_release_assembly_needs_installer_entry(self):
        """Verify the installer entry is required when the release assembly excludes the JAR."""
        self.configure_release_binary(
            release=self.dependency, excludes=f"<exclude>{SEATUNNEL_GROUP}:{CONNECTOR}</exclude>"
        )
        self.expect_failure("config/plugin_config (missing")

    def test_release_scope_override_is_not_a_preinstalled_connector(self):
        """Verify a release test dependency overrides a provided root declaration."""
        self.configure_release_binary(
            common=self.dependency,
            release=self.dependency.replace("<scope>provided</scope>", "<scope>test</scope>"),
        )
        self.expect_failure("config/plugin_config (missing")

    def test_case_insensitive_duplicate_mapping_is_rejected(self):
        """Verify discovery names differing only in case are rejected as duplicates."""
        self.write("plugin-mapping.properties", (
            f"seatunnel.source.Example = {CONNECTOR}\n"
            f"seatunnel.source.example = {CONNECTOR}\n"
        ))
        self.expect_failure("duplicate plugin mapping seatunnel.source.example")

    def test_mapping_to_unknown_artifact_is_rejected(self):
        """Verify the runtime mapping cannot reference an unrecognized connector artifact."""
        self.write("plugin-mapping.properties", (
            f"seatunnel.source.Example = {CONNECTOR}\nseatunnel.source.Typo = connector-typo\n"
        ))
        self.expect_failure("plugin-mapping.properties (references an unknown connector artifact)")

    def test_installer_entry_with_whitespace_is_rejected(self):
        """Verify trailing whitespace is rejected instead of silently fixing an installer entry."""
        self.write("config/plugin_config", f"--connectors-v2--\n{CONNECTOR} \n")
        self.expect_failure("config/plugin_config:2: invalid connector artifact ID")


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
        default_jars = build_dist_registered(
            REPO_ROOT / "seatunnel-dist/pom.xml", profiles=("seatunnel",)
        )
        expected_jars = default_jars - EXCLUDED_FROM_ALL
        self.assertTrue(expected_jars, "Expected connector dependencies in the CI distribution POM")
        root, _ = self.read_descriptor(descriptor)
        missing = expected_jars - assembly_connector_jars(root, expected_jars)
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
