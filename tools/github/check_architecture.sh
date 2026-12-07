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
cd -- "$(dirname -- "${BASH_SOURCE[0]}")/../.."

# Always check all connector registrations, also on pull requests with GITHUB_BASE_REF set.
python3 tools/check_connector_registration.py --base-ref ''
python3 -B -m unittest discover -s tools -p test_architecture_metadata.py

api_tests='**/api/configuration/**/*Test,EnvOptionRuleTest,CatalogTableTest,CatalogTableUtilTest,MultiTableSink*Test'

case "$*" in
    --build)
        modules=:seatunnel-engine-common,:seatunnel-engine-core,:seatunnel-engine-client,:seatunnel-engine-server
        modules+=,:seatunnel-api,:connector-fake,:connector-console
        modules+=,:serializer-api,:serializer-protobuf,:checkpoint-storage-api,:imap-storage-api
        # Some dependencies publish their relocated classes during package, not compile.
        ./mvnw -B -Pci -pl "$modules" -am -Dmaven.test.skip=true -DskipUT=true \
            -Dskip.ui=true -Dlicense.skipAddThirdParty=true package
        # These API behavior assertions stay in seatunnel-api. The upstream reactor modules
        # do not contain the selected tests, so they may run zero tests in this invocation.
        ./mvnw -B -Pci -pl :seatunnel-api -am -Dsurefire.failIfNoSpecifiedTests=false \
            -Dtest="$api_tests" \
            -Dlicense.skipAddThirdParty=true package
        ;;
    --reuse-build)
        # The merge queue has installed the reactor with -DskipTests. The compiled tests
        # and their dependencies already exist, so execute them without rebuilding.
        ./mvnw -B -Pci -pl :seatunnel-api --no-snapshot-updates \
            -Dtest="$api_tests" -Dsurefire.failIfNoSpecifiedTests=true surefire:test
        ;;
    '')
        # Check existing production outputs.
        ;;
    *)
        echo "Usage: $0 [--build|--reuse-build]" >&2
        exit 2
        ;;
esac

./mvnw -B -Pci -pl :seatunnel-ci-tools \
    '-Dtest=**/architecture/*Test' \
    -Darchitecture.repoRoot="$PWD" test
