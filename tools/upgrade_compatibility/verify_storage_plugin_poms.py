#
# Licensed to the Apache Software Foundation (ASF) under one or more
# contributor license agreements.  See the NOTICE file distributed with
# this work for additional information regarding copyright ownership.
# The ASF licenses this file to You under the Apache License, Version 2.0
# (the "License"); you may not use this file except in compliance with
# the License.  You may obtain a copy of the License at
#
#    http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.

"""Compile external users of the two storage plugin POMs published in 3.1.0."""

import subprocess
import sys
from pathlib import Path
from tempfile import TemporaryDirectory
from xml.etree import ElementTree


ROOT = Path(__file__).resolve().parents[2]


def consumer(directory, storage, use_parent, version):
    package = f"org.apache.seatunnel.engine.{storage}.storage.api"
    if storage == "imap":
        api, option = "IMapStorage", "Object"
        identifier = '"external"'
    else:
        api, option = "CheckpointStorage", "String"
        identifier = 'org.apache.seatunnel.shade.org.apache.commons.lang3.StringUtils.trim("external")'
    coordinates = f"""<groupId>org.apache.seatunnel</groupId>
      <artifactId>{storage}-storage-plugins</artifactId><version>{version}</version>"""
    parent, dependencies, annotation = "", "", ""
    if use_parent:
        parent = f"<parent>{coordinates}<relativePath/></parent>"
        annotation = f"@com.google.auto.service.AutoService({api}Factory.class)"
    else:
        dependencies = f"<dependencies><dependency>{coordinates}<type>pom</type></dependency></dependencies>"

    # The released 3.1.0 parents use ${project.version} for their storage API dependency.
    project_version = "" if use_parent and version == "3.1.0" else "<version>${revision}</version>"
    name = f"{storage}-{'parent' if use_parent else 'dependency'}"
    project = directory / name
    source = project / "src/main/java/probe"
    source.mkdir(parents=True)
    (project / "pom.xml").write_text(
        f"""<project>
  <modelVersion>4.0.0</modelVersion>
  {parent}
  <groupId>example</groupId><artifactId>{name}</artifactId>{project_version}
  <properties><revision>9.2.3</revision></properties>
  {dependencies}
</project>
"""
    )
    (source / "ExternalFactory.java").write_text(
        f"""package probe;

import {package}.{api};
import {package}.{api}Factory;
import java.util.Map;

{annotation}
public final class ExternalFactory implements {api}Factory {{
    @Override
    public String factoryIdentifier() {{
        return {identifier};
    }}

    @Override
    public {api} create(Map<String, {option}> configuration) {{
        throw new UnsupportedOperationException();
    }}
}}
"""
    )
    return name


def verify(version):
    wrapper = ROOT / "mvnw"
    with TemporaryDirectory() as tmp:
        directory = Path(tmp)
        modules = [
            consumer(directory, storage, use_parent, version)
            for storage in ("imap", "checkpoint")
            for use_parent in (True, False)
        ]
        module_elements = "\n    ".join(f"<module>{name}</module>" for name in modules)
        (directory / "pom.xml").write_text(
            f"""<project>
  <modelVersion>4.0.0</modelVersion>
  <groupId>example</groupId><artifactId>external-storage-plugins</artifactId><version>1</version>
  <packaging>pom</packaging>
  <modules>
    {module_elements}
  </modules>
</project>
"""
        )
        subprocess.run(
            [
                str(wrapper),
                "-B",
                "--fail-at-end",
                "-f",
                str(directory / "pom.xml"),
                "-Dmaven.compiler.release=11",
                "org.apache.maven.plugins:maven-compiler-plugin:3.10.1:compile",
            ],
            cwd=wrapper.parent,
            check=True,
        )
        for storage, api in (("imap", "IMapStorage"), ("checkpoint", "CheckpointStorage")):
            services = directory / f"{storage}-parent/target/classes/META-INF/services"
            descriptor = services / f"org.apache.seatunnel.engine.{storage}.storage.api.{api}Factory"
            if descriptor.read_text().splitlines() != ["probe.ExternalFactory"]:
                raise AssertionError(f"Invalid generated SPI registration in {descriptor}")


if __name__ == "__main__":
    if len(sys.argv) > 1:
        version = sys.argv[1]
    else:
        version = ElementTree.parse(ROOT / ".flattened-pom.xml").getroot().findtext("{*}version")
    if not version:
        raise ValueError("Missing project version in the installed project's flattened POM")
    verify(version)
