#!/usr/bin/env bash
#
# Licensed to the Apache Software Foundation (ASF) under one or more
# contributor license agreements.  See the NOTICE file distributed with
# this work for additional information regarding copyright ownership.
# The ASF licenses this file to You under the Apache License, Version 2.0
# (the "License"); you may not use this file except in compliance with
# the License.  You may obtain a copy of the License at
#
#     http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.

set -eEuo pipefail

# The JDK 17 build Pod contains the tested engine classpath and the compiled
# ProcessSlotFailoverProbe. At RUNTIME, classpath is a file of absolute classpath
# entries under cp/, and overrides/ holds the probe and optional source overlays.
# The probe must be built with the same engine version as those classpath entries.
if [[ $# -ne 4 ]]; then
    echo "Usage: $0 KUBE_CONTEXT TEST_NAMESPACE BUILD_POD EVIDENCE_DIRECTORY" >&2
    exit 2
fi

context=$1
namespace=$2
builder=$3
evidence=$4
runtime=${RUNTIME:-/tmp/seatunnel-ab124}
image=${PROBE_IMAGE:-eclipse-temurin:17-jdk}
run_id="slot-failover-$(date +%s)-$$"
archive_dir="/tmp/$run_id"
archive_port=18081
members=()
mkdir -p "$evidence"

k() {
    kubectl --context "$context" --namespace "$namespace" "$@"
}

api() {
    k --request-timeout=45s exec "$1" -- curl --silent --show-error --fail-with-body --max-time 35 \
        --data-binary "${3:-}" "http://127.0.0.1:18080/$2"
}

expect() {
    if [[ "$1" != "$2" ]]; then
        printf 'Expected %s, got %s\n' "$2" "$1" >&2
        return 1
    fi
}

await_match() {
    local deadline=$((SECONDS + $1)) pod=$2 endpoint=$3 pattern=$4 payload=${5:-}
    local result=
    while (( SECONDS < deadline )); do
        if result=$(api "$pod" "$endpoint" "$payload" 2>/dev/null) && [[ "$result" == $pattern ]]; then
            printf '%s\n' "$result"
            return 0
        fi
        sleep 1
    done
    printf 'Timed out waiting for %s %s to match %s. Last answer: %s\n' "$pod" "$endpoint" "$pattern" "$result" >&2
    return 1
}

collect_logs() {
    local pod
    for pod in "${members[@]}"; do
        k logs "$pod" >"$evidence/$pod.log" 2>&1 || true
    done
}
trap 'if [[ -n "${members[0]:-}" ]]; then collect_logs; fi' ERR

create_member() {
    k create -f - <<YAML
apiVersion: v1
kind: Pod
metadata:
  name: $1
  labels:
    failover-test: $run_id
spec:
  automountServiceAccountToken: false
  restartPolicy: Never
  activeDeadlineSeconds: 1800
  containers:
    - name: engine
      image: $image
      imagePullPolicy: IfNotPresent
      command: ["/bin/bash", "-ec"]
      args:
        - |
          directory='$runtime'
          until test -f "\$directory/start"; do sleep 1; done
          read -r role cluster address seeds < "\$directory/start"
          cd "\$directory"
          cp="\$directory/overrides:\$(cat classpath)"
          if test -d run; then cd run; fi
          exec java -Xmx384m -XX:ActiveProcessorCount=2 \
            -Djava.io.tmpdir=/dev/shm \
            --add-opens=java.base/java.lang=ALL-UNNAMED \
            --add-opens=java.base/java.nio=ALL-UNNAMED \
            -cp "\$cp" org.apache.seatunnel.engine.e2e.ProcessSlotFailoverProbe \
            "\$role" "\$cluster" "\$address" "\$seeds"
      resources:
        requests: {memory: 384Mi, cpu: 200m}
        limits: {memory: 2048Mi, cpu: "1"}
      securityContext:
        allowPrivilegeEscalation: false
        capabilities:
          drop: ["ALL"]
      volumeMounts:
        - {name: runtime, mountPath: /tmp}
  volumes:
    - name: runtime
      emptyDir: {medium: Memory, sizeLimit: 1Gi}
YAML
}

serve_runtime() {
    builder_ip=$(k get pod "$builder" -o jsonpath='{.status.podIP}')
    archive_url="http://$builder_ip:$archive_port/runtime.tar"
    archive_hash=$(k exec "$builder" -- bash -ec '
        cd "$1"
        directory=$2
        port=$3
        mkdir -p "$directory/files"
        files=(cp classpath overrides)
        if test -d run; then files+=(run); fi
        tar cf "$directory/files/runtime.tar" "${files[@]}"
        nohup java -Xmx64m -XX:ActiveProcessorCount=2 -cp "$1/overrides:$(cat classpath)" \
            org.apache.seatunnel.engine.e2e.ProcessSlotFailoverProbe \
            serve-runtime "$directory/files/runtime.tar" "$port" \
            >"$directory/http.log" 2>&1 </dev/null &
        echo "$!" >"$directory/http.pid"
        curl --head --silent --show-error --fail --retry 5 --retry-connrefused \
            "http://127.0.0.1:$port/runtime.tar" >/dev/null
        sha256sum "$directory/files/runtime.tar" | cut -d " " -f 1
    ' bash "$runtime" "$archive_dir" "$archive_port")
    printf 'Runtime archive SHA-256 %s\n' "$archive_hash"
}

stop_runtime() {
    k exec "$builder" -- bash -c 'if test -f "$1/http.pid"; then kill "$(cat "$1/http.pid")" 2>/dev/null || true; fi' bash "$archive_dir" >/dev/null 2>&1 || true
}

copy_runtime() {
    k exec "$1" -- bash -ec '
        mkdir -p "$1"
        cd "$1"
        curl --noproxy "*" --silent --show-error --fail --retry 3 --retry-all-errors --max-time 90 \
            --output runtime.tar "$2"
        printf "%s  runtime.tar\n" "$3" | sha256sum -c
        tar xm --no-same-owner -f runtime.tar
        rm runtime.tar
    ' bash "$runtime" "$archive_url" "$archive_hash"
}

start_member() {
    printf '%s %s %s %s\n' "$2" "$3" "$4" "$5" |
        k exec -i "$1" -- bash -ec 'cat >"$1/start.tmp"; mv "$1/start.tmp" "$1/start"' bash "$runtime"
}

kill_master() {
    k logs "$1" >"$evidence/$1.log" 2>&1
    date -u '+%FT%TZ'
    k delete pod "$1" --grace-period=0 --force --wait=false
}

run_case() {
    local scenario=$1 cluster="$run_id-$1"
    local first="$cluster-a" second="$cluster-b" third="$cluster-c" worker="$cluster-w"
    local timeout=$2 phase=$3
    local pod address ip_first ip_second ip_third ip_worker seeds
    local -a transfers=()
    members=("$first" "$second" "$third" "$worker")
    printf '\nRunning %s\n' "$scenario"
    for pod in "${members[@]}"; do create_member "$pod"; done
    k wait --for=condition=Ready -l "failover-test=$run_id" pod --timeout=120s
    k get pods "${members[@]}" -o json >"$evidence/$scenario-pods-before.json"
    for pod in "${members[@]}"; do
        copy_runtime "$pod" >"$evidence/$pod-copy.log" 2>&1 &
        transfers+=("$!")
    done
    for address in "${transfers[@]}"; do wait "$address"; done

    ip_first=$(k get pod "$first" -o jsonpath='{.status.podIP}')
    ip_second=$(k get pod "$second" -o jsonpath='{.status.podIP}')
    ip_third=$(k get pod "$third" -o jsonpath='{.status.podIP}')
    ip_worker=$(k get pod "$worker" -o jsonpath='{.status.podIP}')
    seeds="$ip_first,$ip_second,$ip_third"
    start_member "$first" master "$cluster" "$ip_first" "$seeds"
    await_match 180 "$first" state 'true|1|*'
    start_member "$second" master "$cluster" "$ip_second" "$seeds"
    await_match 180 "$second" state 'false|2|*'
    start_member "$third" master "$cluster" "$ip_third" "$seeds"
    await_match 180 "$third" state 'false|3|*'
    start_member "$worker" worker "$cluster" "$ip_worker" "$seeds"
    exercise_failover "$scenario" "$timeout" "$phase" "$first" "$second" "$third" "$worker"
}

exercise_failover() {
    local scenario=$1 timeout=$2 phase=$3 first=$4 second=$5 third=$6 worker=$7
    local worker_identity
    worker_identity=$(await_match 180 "$worker" state 'false|4|*')
    echo "Worker before either failover: $worker_identity"
    await_match 30 "$first" available '1'

    local old replacement old_view new_view old_id old_job old_token old_present
    local new_id new_job new_token new_present operation started
    old=$(api "$first" allocate)
    expect "$(api "$worker" consume "$old")" consumed
    old_view=$(await_match 15 "$worker" slot '*|true' "$old")
    printf 'Old grant: %s\n' "$old_view"

    kill_master "$first"
    await_match 180 "$second" state 'true|3|*'
    await_match 20 "$second" slot '*|true' "$old"
    started=$SECONDS
    expect "$(api "$second" "hold-release?$timeout" "$old")" started
    operation=$(await_match 20 "$second" operation '?*')
    await_match 20 "$second" fault "$phase|0"
    await_match 10 "$worker" slot '*|true' "$old"
    expect "$(api "$second" fault)" "$phase|0"
    if [[ "$phase" == in-flight ]] && (( (SECONDS - started) * 1000 >= timeout )); then
        echo "The second Master outlived its release deadline" >&2
        return 1
    fi
    kill_master "$second"
    if [[ "$phase" == in-flight ]] && (( (SECONDS - started) * 1000 >= timeout )); then
        echo "The second Master deletion was not confirmed before the release deadline" >&2
        return 1
    fi

    await_match 180 "$third" state 'true|2|*'
    started=$SECONDS
    await_match 30 "$worker" slot '*|false' "$old"
    await_match 15 "$third" slot '*|false' "$old"
    printf 'Old grant reclaimed within %s seconds of observing the third Master active\n' "$((SECONDS - started))"
    expect "$(api "$worker" state)" "${worker_identity/false|4|/false|2|}"
    expect "$(api "$third" available)" 1

    replacement=$(api "$third" allocate)
    new_view=$(await_match 15 "$worker" slot '*|true' "$replacement")
    IFS='|' read -r old_id old_job old_token old_present <<<"$old_view"
    IFS='|' read -r new_id new_job new_token new_present <<<"$new_view"
    expect "$new_id|$new_job" "$old_id|$old_job"
    [[ "$new_token" != "$old_token" ]]
    printf 'Replacement grant: %s\n' "$new_view"
    expect "$(api "$third" replay "$operation")" delivered
    expect "$(api "$worker" slot "$replacement")" "$new_view"
    expect "$(api "$third" slot "$replacement")" "$new_view"
    expect "$(api "$third" release "$replacement")" released
    await_match 15 "$worker" slot '*|false' "$replacement"
    await_match 15 "$third" available '1'
    k get pods "$third" "$worker" -o json >"$evidence/$scenario-pods-after.json"
    k logs "$third" >"$evidence/$third.log"
    k logs "$worker" >"$evidence/$worker.log"
    k delete pod "$third" "$worker" --wait=true --timeout=60s
    members=()
    printf 'PASS %s\n' "$scenario"
}

if [[ "${BASH_SOURCE[0]}" == "$0" ]]; then
    trap stop_runtime EXIT
    serve_runtime
    run_case before-timeout 60000 in-flight
    run_case after-timeout 3000 timed-out
fi
