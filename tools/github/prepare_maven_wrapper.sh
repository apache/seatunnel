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
output=${1:?Usage: prepare_maven_wrapper.sh OUTPUT_DIRECTORY}
mkdir -p "$output"
tmp=$(mktemp)
trap 'rm -f "$tmp"' EXIT

property() {
    sed -n "s/^$1=//p" "$properties"
}

download() {
    local source_url=$1 digest=$2 destination=$3
    local path=${source_url#https://repo.maven.apache.org/maven2/}
    for url in "$source_url" "https://maven-central.storage-download.googleapis.com/maven2/$path"; do
        if curl --fail --silent --show-error --location --retry 2 --max-time 120 "$url" -o "$tmp" &&
                printf '%s  %s\n' "$digest" "$tmp" | sha256sum --check --status; then
            cp "$tmp" "$output/$destination"
            return 0
        fi
    done
    echo "Could not download $destination matching the pinned SHA-256 in $properties" >&2
    return 1
}

distribution=$(property distributionUrl)
archive=${distribution##*/}
download "$(property wrapperUrl)" "$(property wrapperSha256Sum)" maven-wrapper.jar
download "$distribution" "$(property distributionSha256Sum)" "$archive"

# Maven Wrapper resolves a relative distribution URL beside its properties on every runner OS.
sed "s|^distributionUrl=.*|distributionUrl=$archive|" "$properties" > "$tmp"
cp "$tmp" "$output/maven-wrapper.properties"
