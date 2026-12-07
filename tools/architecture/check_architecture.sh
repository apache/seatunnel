#!/usr/bin/env bash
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
#

set -euo pipefail
root=$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")/../.." && pwd -P)
cd "$root"

if [[ $# -ne 0 ]]; then
    echo "Usage: $0" >&2
    exit 2
fi

python3 tools/architecture/check_connector_registration.py --base-ref ''
python3 -B -m unittest discover -s tools/architecture

# The bytecode tests report the module path if its production classes are missing.
# This also compiles the Factory verifier along with the other CI-tools tests.
./mvnw -B -Pci -pl :seatunnel-ci-tools -DfailIfNoTests=true test

connectors=$(python3 tools/architecture/check_connector_registration.py --maven-projects)
verifier="$root/seatunnel-ci-tools/target/test-classes"
separator=:
case "$(uname -s)" in CYGWIN*|MINGW*|MSYS*) separator=';' ;; esac
./mvnw -B -T 1C -Pci -pl "$connectors" \
    org.codehaus.mojo:exec-maven-plugin:3.0.0:exec \
    -Dexec.executable=java -Dexec.classpathScope=test \
    "-Dexec.args=-classpath \"$verifier$separator%classpath\" org.apache.seatunnel.architecture.ConnectorFactoryMappings \"$root\" \${project.artifactId}"
