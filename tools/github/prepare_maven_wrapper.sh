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

set -eu

properties=.mvn/wrapper/maven-wrapper.properties
jar=.mvn/wrapper/maven-wrapper.jar
digest=$(sed -n 's/^wrapperSha256Sum=//p' "$properties")
source_url=$(sed -n 's/^wrapperUrl=//p' "$properties")
mirror_url="https://maven-central.storage-download.googleapis.com/maven2/${source_url#https://repo.maven.apache.org/maven2/}"
tmp=$(mktemp)
trap 'rm -f "$tmp"' EXIT

for url in "$source_url" "$mirror_url"; do
    if curl --fail --silent --show-error --location --retry 2 --max-time 30 "$url" -o "$tmp" &&
            printf '%s  %s\n' "$digest" "$tmp" | sha256sum --check --status; then
        cp "$tmp" "$jar"
        exit 0
    fi
done

echo "Could not download Maven wrapper matching the pinned SHA-256 in $properties" >&2
exit 1
