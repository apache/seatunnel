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

all_connectors=false
case "$*" in
    --build)
        modules=:seatunnel-engine-common,:seatunnel-engine-core,:seatunnel-engine-client,:seatunnel-engine-server
        modules+=,:serializer-api,:serializer-protobuf,:checkpoint-storage-api,:imap-storage-api
        # Some dependencies publish their relocated classes during package, not compile.
        ./mvnw -B -Pci -pl "$modules" -am -Dmaven.test.skip=true \
            -Dskip.ui=true -Dlicense.skipAddThirdParty=true package
        ;;
    --all-connectors)
        # The merge queue already built the complete connector reactor and ran Maven validate.
        all_connectors=true
        ;;
    '')
        # Check the existing engine and connector production outputs.
        ;;
    *)
        echo "Usage: $0 [--build | --all-connectors]" >&2
        exit 2
        ;;
esac

./mvnw -B -Pci -pl :seatunnel-ci-tools -Dtest=EngineArchitectureTest,ConnectorOptionsArchitectureTest \
    -Darchitecture.repoRoot="$PWD" -Darchitecture.allConnectors="$all_connectors" test
