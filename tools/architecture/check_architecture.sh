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

# The merge queue has already installed the reactor. A clean checkout builds the same
# inputs in the reactor that runs the verifier so Maven can resolve sibling modules.
connectors=$(python3 tools/architecture/check_connector_registration.py --maven-projects)
if [[ $# -eq 0 ]]; then
    set -- -pl ":seatunnel-engine-client,$connectors" -am package
elif [[ $# -eq 1 && $1 == --reuse-installed ]]; then
    set -- -pl "$connectors"
else
    echo "Usage: $0 [--reuse-installed]" >&2
    exit 2
fi

python3 tools/architecture/check_connector_registration.py --base-ref ''
python3 -B -m unittest discover -s tools/architecture

# Only this CI command adds the verifier to each module's normal test classpath.
# Keep its compiled classes outside the checkout and out of the connector artifacts.
verifier=$(mktemp -d)
trap 'rm -rf -- "$verifier"' EXIT
rules=seatunnel-ci-tools/src/test/java/org/apache/seatunnel/architecture
javac --release 11 -d "$verifier" "$rules/ConnectorFactoryMappings.java"
separator=:
case "$(uname -s)" in CYGWIN*|MINGW*|MSYS*) separator=';' ;; esac
./mvnw -B -T 1C -Pci "$@" \
    org.codehaus.mojo:exec-maven-plugin:3.0.0:exec \
    -Dmaven.test.skip=true -DskipUT=true -Dskip.ui=true -Dlicense.skipAddThirdParty=true \
    -Dexec.executable=java -Dexec.classpathScope=test \
    "-Dexec.args=-classpath \"$verifier$separator%classpath\" org.apache.seatunnel.architecture.ConnectorFactoryMappings \"$root\" \${project.artifactId}"

./mvnw -B -Pci -pl :seatunnel-ci-tools -DfailIfNoTests=true test
