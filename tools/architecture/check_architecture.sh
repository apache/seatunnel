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

if [[ $# -gt 1 || ( $# -eq 1 && $1 != --skip-build ) ]]; then
    echo "Usage: $0 [--skip-build]" >&2
    exit 2
fi

if [[ $# -eq 0 ]]; then
    ./mvnw -B -T 1C clean install -DskipTests \
        -Dskip.ui=true -Dlicense.skipAddThirdParty=true
fi

python3 tools/architecture/check_connector_registration.py --base-ref ''
python3 -B -m unittest discover -s tools/architecture

# Compile the shared JUnit test before running it on each module's own test classpath.
./mvnw -B -Pci -pl :seatunnel-ci-tools test-compile

connectors=$(python3 tools/architecture/check_connector_registration.py --maven-projects)
spi_reports=$(mktemp -d)
trap 'rm -rf -- "$spi_reports"' EXIT
./mvnw -B -T 1C -Pci,architecture-factories -pl ":seatunnel-api,$connectors,:seatunnel-transforms-v2" \
    -Dgroups=architecture -Dtest=PluginFactorySpecificationTest -Dsurefire.failIfNoSpecifiedTests=true \
    "-Darchitecture.testClassesDirectory=$root/seatunnel-ci-tools/target/test-classes" \
    "-Darchitecture.repoRoot=$root" "-Darchitecture.spiReports=$spi_reports" surefire:test

./mvnw -B -Pci -pl :seatunnel-ci-tools -Dgroups=architecture -DfailIfNoTests=true \
    "-Darchitecture.spiReports=$spi_reports" surefire:test
