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

from check_connector_registration import POM_NAMESPACE

REPO_ROOT = Path(__file__).resolve().parent.parent
ASSEMBLY_ROOT = REPO_ROOT / "seatunnel-dist/src/main/assembly"
CONNECTOR = "connector-example"


class ConnectorRegistrationTest(unittest.TestCase):
    """Exercise the full registration check without modifying production metadata."""

    def setUp(self):
        temp = tempfile.TemporaryDirectory()
        self.addCleanup(temp.cleanup)
        self.root = Path(temp.name)
        self.script = self.root / "tools/check_connector_registration.py"
        self.write("tools/check_connector_registration.py", (
            REPO_ROOT / "tools/check_connector_registration.py"
        ).read_text(encoding="utf-8"))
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
        file = self.root / path
        file.parent.mkdir(parents=True, exist_ok=True)
        file.write_text(content, encoding="utf-8")

    @staticmethod
    def pom(content):
        return f'<project xmlns="{POM_NAMESPACE}">{content}</project>'

    def check_registration(self):
        return subprocess.run(
            [sys.executable, self.script, "--base-ref", ""], capture_output=True, text=True
        )

    def expect_failure(self, message):
        result = self.check_registration()
        self.assertEqual(1, result.returncode, result.stdout + result.stderr)
        self.assertIn(message, result.stdout + result.stderr)

    def test_complete_registration_passes(self):
        result = self.check_registration()
        self.assertEqual(0, result.returncode, result.stdout + result.stderr)
        self.assertIn("All 1 connector module(s)", result.stdout)

    def test_multiline_artifact_id_is_still_checked(self):
        self.write(f"seatunnel-connectors-v2/{CONNECTOR}/pom.xml", (
            f"<project><artifactId>\n  {CONNECTOR}\n</artifactId></project>"
        ))
        self.write("config/plugin_config", "--connectors-v2--\n")
        self.expect_failure("config/plugin_config (missing")

    def test_commented_entries_do_not_register_a_connector(self):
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

    def test_dependency_management_does_not_package_a_connector(self):
        self.write("seatunnel-dist/pom.xml", self.pom(
            f"<dependencyManagement><dependencies>{self.dependency}</dependencies>"
            "</dependencyManagement>"
        ))
        self.expect_failure("seatunnel-dist/pom.xml (missing")

    def test_release_profile_can_register_a_connector(self):
        self.write("seatunnel-dist/pom.xml", self.pom(
            f"<profiles><profile><id>release</id><dependencies>{self.dependency}</dependencies>"
            "</profile></profiles>"
        ))
        self.assertEqual(0, self.check_registration().returncode)

    def test_case_insensitive_duplicate_mapping_is_rejected(self):
        self.write("plugin-mapping.properties", (
            f"seatunnel.source.Example = {CONNECTOR}\n"
            f"seatunnel.source.example = {CONNECTOR}\n"
        ))
        self.expect_failure("duplicate plugin mapping seatunnel.source.example")

    def test_mapping_to_unknown_artifact_is_rejected(self):
        self.write("plugin-mapping.properties", (
            f"seatunnel.source.Example = {CONNECTOR}\nseatunnel.source.Typo = connector-typo\n"
        ))
        self.expect_failure("plugin-mapping.properties (references an unknown connector artifact)")

    def test_installer_entry_with_whitespace_is_rejected(self):
        self.write("config/plugin_config", f"--connectors-v2--\n{CONNECTOR} \n")
        self.expect_failure("config/plugin_config:2: invalid connector artifact ID")


class DistributionMetadataTest(unittest.TestCase):
    """Check file routing in the actual assembly descriptors without building distributions."""

    @staticmethod
    def read_descriptor(descriptor):
        root = ET.parse(descriptor).getroot()
        namespace = root.tag.split("}", 1)[0].lstrip("{")
        return root, {"a": namespace}

    def test_binary_distributions_include_installer_config_and_runtime_mapping(self):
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

    @staticmethod
    def selects_file(file_set, path, namespace):
        includes = file_set.findall("a:includes/a:include", namespace)
        excludes = file_set.findall("a:excludes/a:exclude", namespace)
        return (
            (not includes or any(fnmatchcase(path, pattern.text) for pattern in includes))
            and not any(fnmatchcase(path, pattern.text) for pattern in excludes)
        )

    def test_source_distribution_keeps_zip_test_fixtures(self):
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
