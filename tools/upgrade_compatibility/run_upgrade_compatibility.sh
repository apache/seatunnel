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

ROOT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")/../.." >/dev/null; pwd)"
OLD_SEATUNNEL_VERSION="${OLD_SEATUNNEL_VERSION:-3.1.0}"
SCENARIO="${SCENARIO:-generic-fake-localfile}"
WORK_DIR="${WORK_DIR:-${ROOT_DIR}/target/upgrade-compatibility}"
CURRENT_DIST_ARCHIVE="${CURRENT_DIST_ARCHIVE:-}"
JOB_ID="${JOB_ID:-11239001}"
STARTUP_TIMEOUT_SECONDS="${STARTUP_TIMEOUT_SECONDS:-90}"
JOB_TIMEOUT_SECONDS="${JOB_TIMEOUT_SECONDS:-180}"
SAVEPOINT_DELAY_SECONDS="${SAVEPOINT_DELAY_SECONDS:-15}"
MYSQL_HOST="${MYSQL_HOST:-127.0.0.1}"
MYSQL_PORT="${MYSQL_PORT:-3306}"

SCENARIO_DIR="${ROOT_DIR}/tools/upgrade_compatibility/scenarios/${SCENARIO}"
OLD_ARCHIVE="${WORK_DIR}/downloads/apache-seatunnel-${OLD_SEATUNNEL_VERSION}-bin.tar.gz"
OLD_DIST_DIR="${WORK_DIR}/old"
CURRENT_DIST_DIR="${WORK_DIR}/current"
RUN_DIR="${WORK_DIR}/runs/${SCENARIO}"
CHECKPOINT_DIR="${RUN_DIR}/checkpoint"
SINK_DIR="${RUN_DIR}/sink"

OLD_SERVER_PID=""
CURRENT_SERVER_PID=""
OLD_JOB_PID=""
CURRENT_RESTORE_PID=""
SCENARIO_SETUP_STARTED="false"

stage() {
    local message="$1"
    if [ "${GITHUB_ACTIONS:-}" = "true" ]; then
        echo "::group::${message}"
    fi
    echo "==> ${message}"
}

end_stage() {
    if [ "${GITHUB_ACTIONS:-}" = "true" ]; then
        echo "::endgroup::"
    fi
}

fail() {
    echo "ERROR: $*" >&2
    exit 1
}

cleanup() {
    stop_process "${CURRENT_RESTORE_PID}"
    stop_process "${OLD_JOB_PID}"
    stop_process "${OLD_SERVER_PID}"
    stop_process "${CURRENT_SERVER_PID}"
    if [ "${SCENARIO_SETUP_STARTED}" = "true" ]; then
        run_scenario_hook "teardown.sh" || true
    fi
}

stop_process() {
    local pid="$1"
    local signal="${2:-TERM}" children child_pid

    [ -n "${pid}" ] || return 0

    # Take the snapshot before recursing so there is no live process substitution to reap.
    children="$(pgrep -P "${pid}" 2>/dev/null || true)"
    while IFS= read -r child_pid && [ -n "${child_pid}" ]; do
        stop_process "${child_pid}" "${signal}"
    done <<< "${children}"

    if kill -0 "${pid}" >/dev/null 2>&1; then
        kill -s "${signal}" "${pid}" >/dev/null 2>&1 || true
        if ! wait "${pid}" >/dev/null 2>&1; then
            # A descendant belongs to its immediate parent. Let that parent reap it
            # before signalling the parent, including when this script runs as PID 1.
            local attempt
            for attempt in {1..20}; do
                kill -0 "${pid}" >/dev/null 2>&1 || break
                sleep 0.05
            done
        fi
    fi
}

trap cleanup EXIT

require_file() {
    local path="$1"
    [ -f "${path}" ] || fail "Missing required file: ${path}"
}

download_old_distribution() {
    stage "Download SeaTunnel ${OLD_SEATUNNEL_VERSION} distribution"
    mkdir -p "$(dirname "${OLD_ARCHIVE}")"
    if [ -f "${OLD_ARCHIVE}" ]; then
        echo "Using cached archive ${OLD_ARCHIVE}"
        end_stage
        return
    fi

    local file_name="apache-seatunnel-${OLD_SEATUNNEL_VERSION}-bin.tar.gz"
    local urls=(
        "https://downloads.apache.org/seatunnel/${OLD_SEATUNNEL_VERSION}/${file_name}"
        "https://archive.apache.org/dist/seatunnel/${OLD_SEATUNNEL_VERSION}/${file_name}"
    )

    local url
    for url in "${urls[@]}"; do
        echo "Trying ${url}"
        if curl --fail --location --retry 3 --retry-delay 5 --output "${OLD_ARCHIVE}.tmp" "${url}"; then
            mv "${OLD_ARCHIVE}.tmp" "${OLD_ARCHIVE}"
            end_stage
            return
        fi
        rm -f "${OLD_ARCHIVE}.tmp"
    done

    fail "Could not download ${file_name}"
}

find_current_distribution() {
    if [ -n "${CURRENT_DIST_ARCHIVE}" ]; then
        require_file "${CURRENT_DIST_ARCHIVE}"
        echo "${CURRENT_DIST_ARCHIVE}"
        return
    fi

    local -a archives=()
    local archive
    while IFS= read -r archive; do
        archives+=("${archive}")
    done < <(
        find "${ROOT_DIR}/seatunnel-dist/target" -maxdepth 1 \
            -name "apache-seatunnel-*-bin.tar.gz" \
            ! -name "apache-seatunnel-edge-agent-*-bin.tar.gz" \
            ! -name "*-src.tar.gz" \
            | sort
    )

    [ "${#archives[@]}" -gt 0 ] \
        || fail "No current dev distribution found under seatunnel-dist/target"
    [ "${#archives[@]}" -eq 1 ] \
        || fail "Multiple current dev distributions found: ${archives[*]}"
    echo "${archives[0]}"
}

extract_distribution() {
    local archive="$1"
    local target_dir="$2"

    rm -rf "${target_dir}"
    mkdir -p "${target_dir}"
    tar -xzf "${archive}" -C "${target_dir}" --strip-components=1
    require_file "${target_dir}/bin/seatunnel.sh"
    require_file "${target_dir}/bin/seatunnel-cluster.sh"
    chmod +x "${target_dir}/bin/"*.sh
}

render_template() {
    local source="$1"
    local target="$2"

    sed \
        -e "s#__CHECKPOINT_DIR__#${CHECKPOINT_DIR}#g" \
        -e "s#__SINK_DIR__#${SINK_DIR}#g" \
        -e "s#__MYSQL_HOST__#${MYSQL_HOST}#g" \
        -e "s#__MYSQL_PORT__#${MYSQL_PORT}#g" \
        "${source}" > "${target}"
}

run_scenario_hook() {
    local hook_name="$1"
    local hook_path="${SCENARIO_DIR}/${hook_name}"

    if [ ! -f "${hook_path}" ]; then
        return 0
    fi
    [ -x "${hook_path}" ] || fail "Scenario hook is not executable: ${hook_path}"

    SCENARIO="${SCENARIO}" \
        SCENARIO_DIR="${SCENARIO_DIR}" \
        ROOT_DIR="${ROOT_DIR}" \
        RUN_DIR="${RUN_DIR}" \
        CHECKPOINT_DIR="${CHECKPOINT_DIR}" \
        SINK_DIR="${SINK_DIR}" \
        OLD_DIST_DIR="${OLD_DIST_DIR}" \
        CURRENT_DIST_DIR="${CURRENT_DIST_DIR}" \
        OLD_SEATUNNEL_VERSION="${OLD_SEATUNNEL_VERSION}" \
        MYSQL_HOST="${MYSQL_HOST}" \
        MYSQL_PORT="${MYSQL_PORT}" \
        "${hook_path}"
}

is_endless_job() {
    [ -f "${SCENARIO_DIR}/endless" ]
}

prepare_distribution() {
    local dist_dir="$1"

    render_template "${SCENARIO_DIR}/seatunnel.yaml" "${dist_dir}/config/seatunnel.yaml"
    render_template "${SCENARIO_DIR}/job.conf" "${dist_dir}/config/upgrade-compatibility-job.conf"
    render_template "${SCENARIO_DIR}/assert.conf" "${dist_dir}/config/upgrade-compatibility-assert.conf"
}

install_old_release_connectors() {
    stage "Install old-release scenario connectors"
    require_file "${SCENARIO_DIR}/plugin_config"
    cp "${SCENARIO_DIR}/plugin_config" "${OLD_DIST_DIR}/config/plugin_config"
    mkdir -p "${OLD_DIST_DIR}/connectors" "${CURRENT_DIST_DIR}/connectors"

    while IFS= read -r connector || [ -n "${connector}" ]; do
        case "${connector}" in
            ""|\#*) continue ;;
        esac
        if ! compgen -G "${OLD_DIST_DIR}/connectors/${connector}-*.jar" > /dev/null; then
            echo "Installing ${connector}:${OLD_SEATUNNEL_VERSION}"
            "${ROOT_DIR}/mvnw" --batch-mode dependency:copy \
                -Dartifact="org.apache.seatunnel:${connector}:${OLD_SEATUNNEL_VERSION}" \
                -DoutputDirectory="${OLD_DIST_DIR}/connectors" \
                -Dmdep.stripVersion=false
        fi
        # A release upgrade preserves connectors installed separately from the binary.
        if ! compgen -G "${CURRENT_DIST_DIR}/connectors/${connector}-*.jar" > /dev/null; then
            cp "${OLD_DIST_DIR}/connectors/${connector}-"*.jar "${CURRENT_DIST_DIR}/connectors/"
        fi
    done < "${SCENARIO_DIR}/plugin_config"
    end_stage
}

wait_for_log() {
    local log_file="$1"
    local pattern="$2"
    local timeout_seconds="$3"
    local elapsed=0

    until grep -q "${pattern}" "${log_file}" >/dev/null 2>&1; do
        if [[ -n "${4:-}" ]] && ! kill -0 "$4" 2>/dev/null; then
            echo "Member exited before ${pattern} appeared in ${log_file}" >&2
            return 1
        fi
        if [ "${elapsed}" -ge "${timeout_seconds}" ]; then
            echo "Timed out waiting for pattern '${pattern}' in ${log_file}" >&2
            tail -n 200 "${log_file}" >&2 || true
            return 1
        fi
        sleep 1
        elapsed=$((elapsed + 1))
    done
}

run_with_timeout() {
    local timeout_seconds="$1"
    shift
    "$@" &
    local pid=$!
    wait_for_process "${pid}" "${timeout_seconds}"
}

# All watched PIDs are direct children. Poll in the parent so a successful command
# cannot leave a watchdog's sleep behind in a container.
wait_for_process() {
    local pid="$1" timeout_seconds="$2" log_file="${3:-}" expected_exit="${4:-success}"
    local deadline=$((SECONDS + timeout_seconds)) status=0
    while kill -0 "${pid}" 2>/dev/null; do
        if (( SECONDS >= deadline )); then
            stop_process "${pid}" KILL
            echo "Timed out waiting for process ${pid}" >&2
            if [ -n "${log_file}" ]; then
                tail -n 200 "${log_file}" >&2 || true
            fi
            return 124
        fi
        sleep 0.2
    done
    wait "${pid}" 2>/dev/null || status=$?
    if [ "${expected_exit}" = "any" ]; then
        return 0
    fi
    if [ "${status}" -ne 0 ] && [ -n "${log_file}" ]; then
        tail -n 200 "${log_file}" >&2 || true
    fi
    return "${status}"
}

start_cluster() {
    local dist_dir="$1"
    local log_file="$2"
    local engine_log="${dist_dir}/logs/seatunnel-engine-server.log"

    mkdir -p "$(dirname "${log_file}")"
    rm -f "${engine_log}"
    SEATUNNEL_CONFIG="${dist_dir}/config/seatunnel.yaml" \
        "${dist_dir}/bin/seatunnel-cluster.sh" > "${log_file}" 2>&1 &
    local cluster_pid="$!"
    if ! wait_for_log \
        "${engine_log}" "received new worker register" "${STARTUP_TIMEOUT_SECONDS}" "${cluster_pid}"; then
        tail -n 200 "${log_file}" >&2 || true
        stop_process "${cluster_pid}"
        return 1
    fi
    printf -v "$3" '%s' "${cluster_pid}"
}

start_old_job() {
    local dist_dir="$1"
    local log_file="$2"

    mkdir -p "$(dirname "${log_file}")"
    "${dist_dir}/bin/seatunnel.sh" \
        --config "${dist_dir}/config/upgrade-compatibility-job.conf" \
        --name "upgrade-compatibility-${SCENARIO}" \
        --set-job-id "${JOB_ID}" \
        > "${log_file}" 2>&1 &
    OLD_JOB_PID="$!"
}

savepoint_job() {
    local dist_dir="$1"
    local log_file="$2"

    "${dist_dir}/bin/seatunnel.sh" -s "${JOB_ID}" > "${log_file}" 2>&1
}

cancel_job() {
    local dist_dir="$1"
    local log_file="$2"

    "${dist_dir}/bin/seatunnel.sh" --cancel "${JOB_ID}" > "${log_file}" 2>&1
}

restore_current_job() {
    local dist_dir="$1"
    local log_file="$2"

    run_with_timeout "${JOB_TIMEOUT_SECONDS}" \
        "${dist_dir}/bin/seatunnel.sh" \
        --config "${dist_dir}/config/upgrade-compatibility-job.conf" \
        --name "upgrade-compatibility-${SCENARIO}-restore" \
        -r "${JOB_ID}" \
        > "${log_file}" 2>&1
}

start_current_restore_job() {
    local dist_dir="$1"
    local log_file="$2"

    mkdir -p "$(dirname "${log_file}")"
    "${dist_dir}/bin/seatunnel.sh" \
        --config "${dist_dir}/config/upgrade-compatibility-job.conf" \
        --name "upgrade-compatibility-${SCENARIO}-restore" \
        -r "${JOB_ID}" \
        > "${log_file}" 2>&1 &
    CURRENT_RESTORE_PID="$!"
}

assert_output() {
    local dist_dir="$1"
    local log_file="$2"

    run_with_timeout "${JOB_TIMEOUT_SECONDS}" \
        "${dist_dir}/bin/seatunnel.sh" \
        --config "${dist_dir}/config/upgrade-compatibility-assert.conf" \
        --name "upgrade-compatibility-${SCENARIO}-assert" \
        > "${log_file}" 2>&1
}

assert_output_with_retry() {
    local dist_dir="$1"
    local log_file="$2"
    local timeout_seconds="$3"
    local elapsed=0

    until assert_output "${dist_dir}" "${log_file}"; do
        if [ "${elapsed}" -ge "${timeout_seconds}" ]; then
            tail -n 200 "${log_file}" >&2 || true
            return 1
        fi
        sleep 5
        elapsed=$((elapsed + 5))
    done
}

run_isolated_launcher() {
    local dist="$1" rpc="$2" store="$3"
    local log_file="${dist}/${rpc}-launcher.log"
    SEATUNNEL_HOME="${dist}" SEATUNNEL_CONFIG="${dist}/config/seatunnel.yaml" \
        run_with_timeout "${JOB_TIMEOUT_SECONDS}" bash "${dist}/bin/seatunnel-cluster.sh" --role worker \
        > "${log_file}" 2>&1
    grep -Fq "Started isolated worker using ${rpc} and ${store}" "${log_file}" || fail "Isolated member startup failed; see ${log_file}"
}

verify_isolated_launcher() {
    local dist="${RUN_DIR}/isolated-member" java_bin="${JAVA_HOME:+${JAVA_HOME}/bin/}"
    local classes="${dist}/provider" jar
    mkdir -p "${dist}/bin" "${dist}/lib" "${dist}/config" "${classes}/META-INF/services"
    cp "${CURRENT_DIST_DIR}/bin/seatunnel-cluster.sh" "${dist}/bin/"
    ln -snf "${CURRENT_DIST_DIR}/starter" "${dist}/starter"
    for jar in "${CURRENT_DIST_DIR}"/lib/*.jar; do
        case "${jar##*/}" in *hazelcast*) continue ;; esac
        ln -snf "${jar}" "${dist}/lib/"
    done
    touch "${dist}/config/jvm_worker_options"
    cat > "${dist}/config/seatunnel.yaml" <<'YAML'
seatunnel:
  engine:
    backup-count: 3
    cluster:
      backend: upgrade-probe
YAML
    "${java_bin}javac" --release 11 -cp "${dist}/starter/seatunnel-starter.jar" -d "${classes}" \
        "${ROOT_DIR}/tools/upgrade_compatibility/fixtures/IsolatedMemberProbe.java"
    printf '%s\n' IsolatedMemberProbe > "${classes}/META-INF/services/org.apache.seatunnel.engine.server.MemberProvider"
    printf '%s\n' IsolatedMemberProbe > "${classes}/META-INF/services/org.apache.seatunnel.engine.config.BackendOptions"
    printf '%s\n' 'IsolatedMemberProbe$ProbeTransport' > "${classes}/META-INF/services/org.apache.seatunnel.engine.rpc.MemberRpcTransport\$Provider"
    printf '%s\n' 'IsolatedMemberProbe$ProbeStore' > "${classes}/META-INF/services/org.apache.seatunnel.engine.store.MemberStateStoreProvider"
    "${java_bin}jar" cf "${dist}/lib/probe.jar" -C "${classes}" .
    run_isolated_launcher "${dist}" grpc rocksdb
    cat >> "${dist}/config/seatunnel.yaml" <<'YAML'
    rpc:
      transport: probe-rpc
    store:
      backend: probe-store
YAML
    run_isolated_launcher "${dist}" probe-rpc probe-store
}

verify_storage_plugins() {
    local classes="$1" old_classpath="$2" current_classpath="$3"
    local java_bin="${JAVA_HOME:+${JAVA_HOME}/bin/}"
    local plugin_dir="${classes}/release-plugins" plugin_jar="${classes}/release-storage-plugins.jar"
    mkdir -p "${plugin_dir}"
    # Run the unchanged implementation bytecode from the released distribution against the new SPI.
    (cd "${plugin_dir}" && "${java_bin}jar" xf "${OLD_DIST_DIR}/starter/seatunnel-starter.jar" \
        org/apache/seatunnel/engine/imap/storage/file org/apache/seatunnel/engine/checkpoint/storage/localfile \
        org/apache/seatunnel/engine/checkpoint/storage/hdfs \
        META-INF/services/org.apache.seatunnel.engine.imap.storage.api.IMapStorageFactory \
        META-INF/services/org.apache.seatunnel.engine.checkpoint.storage.api.CheckpointStorageFactory)
    "${java_bin}jar" cf "${plugin_jar}" -C "${plugin_dir}" .
    run_with_timeout "${JOB_TIMEOUT_SECONDS}" "${java_bin}java" -cp "${classes}:${plugin_jar}:${current_classpath}" \
        LegacyStorageSpiProbe write "${classes}/release-storage" release-storage-plugins.jar
    run_with_timeout "${JOB_TIMEOUT_SECONDS}" "${java_bin}java" -cp "${classes}:${current_classpath}" \
        LegacyStorageSpiProbe read "${classes}/release-storage"
    run_with_timeout "${JOB_TIMEOUT_SECONDS}" "${java_bin}java" -cp "${classes}:${current_classpath}" \
        LegacyStorageSpiProbe write "${classes}/current-storage"
    run_with_timeout "${JOB_TIMEOUT_SECONDS}" "${java_bin}java" -cp "${classes}:${old_classpath}" \
        LegacyStorageSpiProbe read "${classes}/current-storage" seatunnel-starter.jar
}

verify_release_sdk() {
    local classes="${RUN_DIR}/release-sdk-classes"
    local old_classpath="${OLD_DIST_DIR}/starter/seatunnel-starter.jar:${OLD_DIST_DIR}/lib/*:${OLD_DIST_DIR}/starter/logging/*"
    local current_classpath="${CURRENT_DIST_DIR}/starter/seatunnel-starter.jar:${CURRENT_DIST_DIR}/lib/*:${CURRENT_DIST_DIR}/starter/logging/*"
    local planner_classpath="${CURRENT_DIST_DIR}/starter/seatunnel-starter.jar:${CURRENT_DIST_DIR}/starter/logging/*"
    local hadoop_jar
    for hadoop_jar in "${CURRENT_DIST_DIR}"/lib/seatunnel-shade-hadoop*.jar; do
        planner_classpath+=":${hadoop_jar}"
    done
    local streaming_job="${ROOT_DIR}/seatunnel-e2e/seatunnel-engine-e2e/connector-seatunnel-e2e-base/src/test/resources/stream_fake_to_console_savepoint_cluster_restart.conf"
    local java_bin="${JAVA_HOME:+${JAVA_HOME}/bin/}"
    mkdir -p "${classes}"
    "${java_bin}javac" --release 11 -cp "${old_classpath}" -d "${classes}" \
        "${ROOT_DIR}/tools/upgrade_compatibility/fixtures/LegacyJobGraphProbe.java" \
        "${ROOT_DIR}/tools/upgrade_compatibility/fixtures/LegacyRestResourceProbe.java"
    "${java_bin}java" -cp "${classes}:${current_classpath}" LegacyRestResourceProbe
    "${java_bin}java" -cp "${classes}:${old_classpath}" LegacyJobGraphProbe write "${classes}/released-dag.bin"
    "${java_bin}java" -cp "${classes}:${current_classpath}" LegacyJobGraphProbe read "${classes}/released-dag.bin"
    "${java_bin}java" -cp "${classes}:${current_classpath}" LegacyJobGraphProbe write "${classes}/current-dag.bin"
    "${java_bin}java" -cp "${classes}:${old_classpath}" LegacyJobGraphProbe read "${classes}/current-dag.bin"
    verify_isolated_launcher
    run_with_timeout "${JOB_TIMEOUT_SECONDS}" "${java_bin}java" -cp "${current_classpath}" \
        "${ROOT_DIR}/tools/upgrade_compatibility/fixtures/ZetaDistributionProbe.java" "${CURRENT_DIST_DIR}"
    run_with_timeout "${JOB_TIMEOUT_SECONDS}" "${java_bin}java" "-DSEATUNNEL_HOME=${CURRENT_DIST_DIR}" \
        -cp "${planner_classpath}" "${ROOT_DIR}/tools/upgrade_compatibility/fixtures/ConnectorPlanningProbe.java" \
        "${CURRENT_DIST_DIR}/config/upgrade-compatibility-assert.conf"
    "${java_bin}javac" --release 11 -cp "${old_classpath}" -d "${classes}" \
        "${ROOT_DIR}/tools/upgrade_compatibility/fixtures/LegacySdkProbe.java" \
        "${ROOT_DIR}/tools/upgrade_compatibility/fixtures/LegacySlotProfileProbe.java" \
        "${ROOT_DIR}/tools/upgrade_compatibility/fixtures/LegacyStorageSpiProbe.java" \
        "${ROOT_DIR}/tools/upgrade_compatibility/fixtures/LegacyTaskMetricsProbe.java"
    local release_metrics="${classes}/release-metrics.bin" restored_metrics="${classes}/restored-metrics.bin"
    run_with_timeout "${JOB_TIMEOUT_SECONDS}" "${java_bin}java" -cp "${classes}:${old_classpath}" \
        LegacyTaskMetricsProbe write "${release_metrics}"
    run_with_timeout "${JOB_TIMEOUT_SECONDS}" "${java_bin}java" -cp "${classes}:${current_classpath}" \
        "${ROOT_DIR}/tools/upgrade_compatibility/fixtures/TaskMetricsFrameProbe.java" "${release_metrics}" "${restored_metrics}"
    run_with_timeout "${JOB_TIMEOUT_SECONDS}" "${java_bin}java" -cp "${classes}:${old_classpath}" \
        LegacyTaskMetricsProbe read "${restored_metrics}"
    verify_storage_plugins "${classes}" "${old_classpath}" "${current_classpath}"
    local slot_fixture="${classes}/release-slot-allocation.bin"
    "${java_bin}java" -cp "${classes}:${old_classpath}" LegacySlotProfileProbe write "${slot_fixture}"
    "${java_bin}java" -cp "${classes}:${current_classpath}" LegacySlotProfileProbe verify "${slot_fixture}"
    "${java_bin}java" -cp "${classes}:${old_classpath}" LegacySlotProfileProbe read-back "${slot_fixture}"
    run_with_timeout "${JOB_TIMEOUT_SECONDS}" "${java_bin}java" -cp "${classes}:${current_classpath}" \
        "-Dseatunnel.config=${CURRENT_DIST_DIR}/config/seatunnel.yaml" \
        "-Dhazelcast.config=${CURRENT_DIST_DIR}/config/hazelcast.yaml" \
        LegacySdkProbe "${CURRENT_DIST_DIR}/config/hazelcast-client.yaml" "${JOB_ID}" "${streaming_job}"
}

verify_rest_submission() {
    local job=873103 url="http://127.0.0.1:8080"
    local submit="${RUN_DIR}/logs/rest-submit.json" status="${RUN_DIR}/logs/rest-status.json"
    curl --noproxy '*' --fail --silent --show-error --max-time "${JOB_TIMEOUT_SECONDS}" \
        -H 'Content-Type: text/plain' --data-binary "@${CURRENT_DIST_DIR}/config/v2.batch.config.template" \
        "${url}/submit-job?format=hocon&jobId=${job}&jobName=rest-member-submission" > "${submit}"
    grep -Eq '"jobId"[[:space:]]*:[[:space:]]*"?'"${job}"'"?' "${submit}" || fail "Unexpected REST submission response: $(cat "${submit}")"
    local deadline=$((SECONDS + JOB_TIMEOUT_SECONDS))
    until curl --noproxy '*' --fail --silent --max-time 10 "${url}/job-info/${job}" > "${status}" \
        && grep -Eq '"jobStatus"[[:space:]]*:[[:space:]]*"FINISHED"' "${status}"; do
        if grep -Eq '"jobStatus"[[:space:]]*:[[:space:]]*"(FAILED|CANCELED)"' "${status}" || (( SECONDS >= deadline )); then
            fail "REST job ${job} did not finish: $(cat "${status}")"
        fi
        sleep 1
    done
}

verify_rpc_submission() {
    local job=873104 endpoint="http://127.0.0.1:8080/zeta/rpc"
    local cli="${CURRENT_DIST_DIR}/bin/seatunnel.sh" job_config="${RUN_DIR}/rpc-job.json"
    local status="${RUN_DIR}/logs/rpc-status.log" expected
    cat > "${job_config}" <<'JSON'
{
  "env": {"job.mode":"STREAMING","parallelism":1,"checkpoint.interval":10000},
  "source": [{"plugin_name":"FakeSource","row.num":100000,"split.num":1,"split.read-interval":1000,
              "schema":{"fields":{"id":"int"}}}],
  "sink": [{"plugin_name":"Console"}]
}
JSON
    run_with_timeout "${JOB_TIMEOUT_SECONDS}" "${cli}" rpc "${endpoint}" submit "${job}" "${job_config}" \
        > "${RUN_DIR}/logs/rpc-submit.log" 2>&1
    for expected in RUNNING CANCELED; do
        if [ "${expected}" = CANCELED ]; then
            run_with_timeout "${JOB_TIMEOUT_SECONDS}" "${cli}" rpc "${endpoint}" cancel "${job}" \
                > "${RUN_DIR}/logs/rpc-cancel.log" 2>&1
        fi
        local deadline=$((SECONDS + JOB_TIMEOUT_SECONDS))
        until run_with_timeout 35 "${cli}" rpc "${endpoint}" status "${job}" > "${status}" 2>&1 \
            && grep -Fxq "${expected}" "${status}"; do
            if grep -Eq '^(FAILED|FINISHED)$' "${status}" || (( SECONDS >= deadline )); then
                fail "RPC job ${job} did not reach ${expected}; see ${status}"
            fi
            sleep 1
        done
    done
}

run_scenario() {
    stage "Prepare scenario ${SCENARIO}"
    require_file "${SCENARIO_DIR}/seatunnel.yaml"
    require_file "${SCENARIO_DIR}/job.conf"
    require_file "${SCENARIO_DIR}/assert.conf"

    rm -rf "${RUN_DIR}"
    mkdir -p "${CHECKPOINT_DIR}" "${SINK_DIR}" "${RUN_DIR}/logs"
    prepare_distribution "${OLD_DIST_DIR}"
    prepare_distribution "${CURRENT_DIST_DIR}"
    SCENARIO_SETUP_STARTED="true"
    run_scenario_hook "setup.sh"
    end_stage

    stage "Create savepoint with SeaTunnel ${OLD_SEATUNNEL_VERSION}"
    start_cluster "${OLD_DIST_DIR}" "${RUN_DIR}/logs/old-server.log" OLD_SERVER_PID
    start_old_job "${OLD_DIST_DIR}" "${RUN_DIR}/logs/old-job.log"
    sleep "${SAVEPOINT_DELAY_SECONDS}"
    if ! savepoint_job "${OLD_DIST_DIR}" "${RUN_DIR}/logs/old-savepoint.log"; then
        tail -n 200 "${RUN_DIR}/logs/old-savepoint.log" >&2 || true
        fail "Savepoint failed on SeaTunnel ${OLD_SEATUNNEL_VERSION}"
    fi
    if is_endless_job; then
        cancel_job "${OLD_DIST_DIR}" "${RUN_DIR}/logs/old-cancel.log" || true
        wait_for_process "${OLD_JOB_PID}" "${JOB_TIMEOUT_SECONDS}" "${RUN_DIR}/logs/old-job.log" any
    else
        wait_for_process "${OLD_JOB_PID}" "${JOB_TIMEOUT_SECONDS}" "${RUN_DIR}/logs/old-job.log"
    fi
    OLD_JOB_PID=""
    stop_process "${OLD_SERVER_PID}"
    OLD_SERVER_PID=""
    end_stage

    stage "Restore savepoint with current dev"
    start_cluster "${CURRENT_DIST_DIR}" "${RUN_DIR}/logs/current-server.log" CURRENT_SERVER_PID
    if is_endless_job; then
        start_current_restore_job "${CURRENT_DIST_DIR}" "${RUN_DIR}/logs/current-restore.log"
        sleep "${SAVEPOINT_DELAY_SECONDS}"
    else
        if ! restore_current_job "${CURRENT_DIST_DIR}" "${RUN_DIR}/logs/current-restore.log"; then
            tail -n 200 "${RUN_DIR}/logs/current-restore.log" >&2 || true
            fail "Restore failed on current dev"
        fi
    fi
    # Reuse the output assertion job to exercise a released client's submission against
    # the upgraded server. The restore itself above still uses the current client.
    local verification_client="${CURRENT_DIST_DIR}"
    if [ "${OLD_SEATUNNEL_VERSION}" = "3.1.0" ]; then
        verification_client="${OLD_DIST_DIR}"
    fi
    if ! assert_output "${verification_client}" "${RUN_DIR}/logs/current-assert.log"; then
        if ! assert_output_with_retry "${verification_client}" "${RUN_DIR}/logs/current-assert.log" "${JOB_TIMEOUT_SECONDS}"; then
            tail -n 200 "${RUN_DIR}/logs/current-assert.log" >&2 || true
            fail "Restored output assertion failed"
        fi
    fi
    if [ "${OLD_SEATUNNEL_VERSION}" = "3.1.0" ]; then
        if [ "${SCENARIO}" = "generic-fake-localfile" ]; then
            verify_rest_submission
            verify_rpc_submission
        fi
        verify_release_sdk > "${RUN_DIR}/logs/release-sdk.log" 2>&1
        run_with_timeout "${JOB_TIMEOUT_SECONDS}" "${verification_client}/bin/seatunnel.sh" --list \
            > "${RUN_DIR}/logs/release-client-list.log" 2>&1
        awk -v id="${JOB_ID}" '"job:" $1 == "job:" id { found=1 } END { exit !found }' \
            "${RUN_DIR}/logs/release-client-list.log" \
            || fail "SeaTunnel ${OLD_SEATUNNEL_VERSION} client did not list restored job ${JOB_ID}"
    fi
    if is_endless_job; then
        if ! cancel_job "${verification_client}" "${RUN_DIR}/logs/current-cancel.log" && [ "${OLD_SEATUNNEL_VERSION}" = "3.1.0" ]; then
            fail "SeaTunnel 3.1.0 client could not cancel the restored job"
        fi
        wait_for_process "${CURRENT_RESTORE_PID}" "${JOB_TIMEOUT_SECONDS}" "${RUN_DIR}/logs/current-restore.log" any
        CURRENT_RESTORE_PID=""
    fi
    stop_process "${CURRENT_SERVER_PID}"
    CURRENT_SERVER_PID=""
    run_scenario_hook "teardown.sh"
    SCENARIO_SETUP_STARTED="false"
    end_stage
}

stage_mixed_member() {
    local distribution="$1" member_dir="$2" cluster_name="$3"
    mkdir -p "${member_dir}/logs"
    cp -a "${distribution}/bin" "${distribution}/config" "${member_dir}/"
    local dir
    for dir in starter lib connectors plugins; do
        if [ -d "${distribution}/${dir}" ]; then
            ln -s "${distribution}/${dir}" "${member_dir}/${dir}"
        fi
    done
    # Each member advertises its regular role-specific port. The test
    # clusters run sequentially, and their distinct names isolate registration.
    sed -i "s/cluster-name: seatunnel/cluster-name: ${cluster_name}/" "${member_dir}"/config/hazelcast*.yaml
    sed -i 's/enable-http: true/enable-http: false/' "${member_dir}/config/seatunnel.yaml"
}

latest_checkpoint_id() {
    find "$1" -name '*.ser' | sed -n 's/.*-\([0-9][0-9]*\)\.ser$/\1/p' | sort -n | tail -1
}

# Recover the running release job after an abrupt stop. The new JVM receives no submit request.
verify_persisted_job_recovery() {
    local name="persisted-job" job=873102
    local dir="${RUN_DIR}/${name}" released="${RUN_DIR}/${name}/release" upgraded="${RUN_DIR}/${name}/upgraded"
    local job_conf="${dir}/job.conf" sink="${dir}/output" assertion="${dir}/assert.conf"
    stage "Recover a running 3.1.0 job from its file MapStore"
    stage_mixed_member "${OLD_DIST_DIR}" "${released}" "${name}"
    stage_mixed_member "${CURRENT_DIST_DIR}" "${upgraded}" "${name}"
    mkdir -p "${sink}"
    # Keep producing rows across the process boundary. Each of the 20 splits contains five rows.
    sed -e "s|__SINK_DIR__|${sink}|g" -e 's/split.num = 5/split.num = 20/' \
        "${SCENARIO_DIR}/job.conf" > "${job_conf}"
    sed "s|__SINK_DIR__|${sink}|g" "${SCENARIO_DIR}/assert.conf" > "${assertion}"
    cat >> "${released}/config/hazelcast.yaml" <<EOF
  map:
    "engine*":
      map-store:
        enabled: true
        initial-mode: EAGER
        factory-class-name: org.apache.seatunnel.engine.server.persistence.FileMapStoreFactory
        properties:
          type: hdfs
          namespace: "${dir}/wal"
          clusterName: ${name}
          storage.type: hdfs
          fs.defaultFS: file:///
EOF
    cp "${released}/config/hazelcast.yaml" "${upgraded}/config/hazelcast.yaml"
    start_cluster "${released}" "${released}/logs/launch.log" OLD_SERVER_PID
    run_with_timeout "${JOB_TIMEOUT_SECONDS}" "${released}/bin/seatunnel.sh" --async \
        --config "${job_conf}" --name "${name}" --set-job-id "${job}" > "${dir}/submit.log" 2>&1
    local java_bin="${JAVA_HOME:+${JAVA_HOME}/bin/}"
    local old_classpath="${released}/starter/seatunnel-starter.jar:${released}/lib/*:${released}/starter/logging/*"
    "${java_bin}javac" --release 11 -cp "${old_classpath}" -d "${dir}" \
        "${ROOT_DIR}/tools/upgrade_compatibility/fixtures/LegacyMapStoreExpiryProbe.java"
    run_with_timeout "${JOB_TIMEOUT_SECONDS}" "${java_bin}java" -cp "${dir}:${old_classpath}" \
        LegacyMapStoreExpiryProbe write "${released}/config/hazelcast-client.yaml" "${dir}/expires-at" \
        > "${dir}/release-expiry.log" 2>&1
    wait_for_log "${released}/logs/seatunnel-engine-server.log" \
        "start notify checkpoint completed, job id: ${job}, pipeline id: 1, checkpoint id: 2[.]" "${JOB_TIMEOUT_SECONDS}"
    kill -KILL "${OLD_SERVER_PID}"
    wait "${OLD_SERVER_PID}" 2>/dev/null || true
    OLD_SERVER_PID=""
    local release_rows
    release_rows=$(find "${sink}" -maxdepth 1 -name '*.txt' -type f -exec awk 'END {print NR}' {} +)
    (( ${release_rows:-0} < 100 )) || fail "All test rows had already been committed before the release stopped"
    local map
    for map in engine_runningJobInfo engine_ownedSlotProfilesIMap; do
        find "${dir}/wal/${name}/${map}" -name wal.txt -size +0c -print | grep -q . \
            || fail "Missing release WAL for ${map}"
    done
    local latest
    latest="$(latest_checkpoint_id "${CHECKPOINT_DIR}/${job}")"
    [ -n "${latest}" ] || fail "The release checkpoint files are missing"

    start_cluster "${upgraded}" "${upgraded}/logs/launch.log" CURRENT_SERVER_PID
    local log="${upgraded}/logs/seatunnel-engine-server.log"
    # Recovery also re-notifies completion of the last release checkpoint.
    local recovered deadline=$((SECONDS + JOB_TIMEOUT_SECONDS))
    while true; do
        recovered="$(latest_checkpoint_id "${CHECKPOINT_DIR}/${job}")"
        if [[ -n "${recovered}" && "${recovered}" -gt "${latest}" ]]; then
            break
        fi
        (( SECONDS < deadline )) || fail "The recovered job did not advance past checkpoint ${latest}"
        sleep 1
    done
    wait_for_log "${log}" \
        "start notify checkpoint completed, job id: ${job}, pipeline id: 1, checkpoint id: ${recovered}[.]" "${JOB_TIMEOUT_SECONDS}"
    if grep -q 'Could not load keys from map store' "${log}"; then
        fail "A released MapStore record could not be loaded"
    fi
    run_with_timeout "${JOB_TIMEOUT_SECONDS}" "${java_bin}java" -cp "${dir}:${old_classpath}" \
        LegacyMapStoreExpiryProbe verify "${upgraded}/config/hazelcast-client.yaml" "${dir}/expires-at" \
        > "${dir}/recovered-expiry.log" 2>&1
    run_with_timeout "${JOB_TIMEOUT_SECONDS}" "${released}/bin/seatunnel.sh" --list > "${dir}/list.log" 2>&1
    awk -v id="${job}" '"job:" $1 == "job:" id && $3 == "RUNNING" { found=1 } END { exit !found }' \
        "${dir}/list.log" || fail "The released client did not observe its recovered job"
    local rows
    deadline=$((SECONDS + JOB_TIMEOUT_SECONDS))
    while true; do
        rows=$(find "${sink}" -maxdepth 1 -name '*.txt' -type f -exec awk 'END {print NR}' {} +)
        if (( ${rows:-0} >= 100 )); then
            break
        fi
        (( SECONDS < deadline )) || fail "Recovered job committed ${rows:-0} of 100 rows (${release_rows:-0} before restart)"
        sleep 1
    done
    run_with_timeout "${JOB_TIMEOUT_SECONDS}" "${released}/bin/seatunnel.sh" --config "${assertion}" \
        --name persisted-output-assert > "${dir}/output-assert.log" 2>&1
    run_with_timeout "${JOB_TIMEOUT_SECONDS}" "${released}/bin/seatunnel.sh" --cancel "${job}" > "${dir}/cancel.log" 2>&1
    stop_process "${CURRENT_SERVER_PID}"
    CURRENT_SERVER_PID=""
    end_stage
}

verify_mixed_members() {
    local name="$1" master_dist="$2" worker_dist="$3"
    local dir="${RUN_DIR}/${name}" job_id=873101
    local master="${dir}/master" worker="${dir}/worker"
    stage "Run a batch job on ${name}"
    stage_mixed_member "${master_dist}" "${master}" "${name}"
    stage_mixed_member "${worker_dist}" "${worker}" "${name}"

    # A current FakeSource reader must resolve its enumerator on the release coordinator.
    # Keep this diagnostic confined to the fixture and the one member performing the lookup.
    if [ "${master_dist}" = "${OLD_DIST_DIR}" ] && [ "${worker_dist}" = "${CURRENT_DIST_DIR}" ]; then
        cat >> "${worker}/config/log4j2.properties" <<'EOF'

logger.memberQuery.name=org.apache.seatunnel.engine.server.rpc.hazelcast.HazelcastTaskGroupQueries
logger.memberQuery.level=DEBUG
EOF
    fi

    if [ "${master_dist}" = "${CURRENT_DIST_DIR}" ] && [ "${worker_dist}" = "${CURRENT_DIST_DIR}" ]; then
        cat >> "${master}/config/log4j2.properties" <<'EOF'

logger.forwardedClient.name=org.apache.seatunnel.engine.server.rpc.MemberClientGateway
logger.forwardedClient.level=DEBUG
EOF
    fi

    "${master}/bin/seatunnel-cluster.sh" -r master > "${master}/logs/launch.log" 2>&1 &
    OLD_SERVER_PID=$!
    wait_for_log "${master}/logs/seatunnel-engine-master.log" "is STARTED" "${STARTUP_TIMEOUT_SECONDS}"
    "${worker}/bin/seatunnel-cluster.sh" -r worker > "${worker}/logs/launch.log" 2>&1 &
    CURRENT_SERVER_PID=$!
    wait_for_log "${master}/logs/seatunnel-engine-master.log" "received new worker register" "${STARTUP_TIMEOUT_SECONDS}"

    run_with_timeout "${JOB_TIMEOUT_SECONDS}" "${master}/bin/seatunnel.sh" \
        --config "${master}/config/v2.batch.config.template" --name "${name}" --set-job-id "${job_id}" \
        > "${dir}/submit.log" 2>&1
    run_with_timeout "${JOB_TIMEOUT_SECONDS}" "${master}/bin/seatunnel.sh" --list > "${dir}/list.log" 2>&1
    awk -v id="${job_id}" '"job:" $1 == "job:" id && $3 == "FINISHED" { found=1 } END { exit !found }' \
        "${dir}/list.log" || fail "Job ${job_id} did not finish on ${name}"
    if [ "${master_dist}" = "${OLD_DIST_DIR}" ] && [ "${worker_dist}" = "${CURRENT_DIST_DIR}" ]; then
        local java_bin="${JAVA_HOME:+${JAVA_HOME}/bin/}"
        local current_cp="${CURRENT_DIST_DIR}/starter/seatunnel-starter.jar:${CURRENT_DIST_DIR}/lib/*:${CURRENT_DIST_DIR}/starter/logging/*"
        run_with_timeout "${JOB_TIMEOUT_SECONDS}" "${java_bin}java" -cp "${current_cp}" \
            "${ROOT_DIR}/tools/upgrade_compatibility/fixtures/FinishedJobStatusCountProbe.java" \
            "${master}/config/hazelcast-client.yaml" 5801 > "${dir}/released-partition-count.log" 2>&1
        grep -q 'Sending GET_ADDRESS .*using the 3.1.0 member operation' "${worker}/logs/seatunnel-engine-worker.log" \
            || fail "Current worker did not resolve its enumerator through the release coordinator"
    fi
    if [ "${master_dist}" = "${CURRENT_DIST_DIR}" ] && [ "${worker_dist}" = "${CURRENT_DIST_DIR}" ]; then
        local java_bin="${JAVA_HOME:+${JAVA_HOME}/bin/}"
        local released_cp="${OLD_DIST_DIR}/starter/seatunnel-starter.jar:${OLD_DIST_DIR}/lib/*:${OLD_DIST_DIR}/starter/logging/*"
        run_with_timeout "${JOB_TIMEOUT_SECONDS}" "${java_bin}java" "-DSEATUNNEL_HOME=${OLD_DIST_DIR}" -cp "${released_cp}" \
            "${ROOT_DIR}/tools/upgrade_compatibility/fixtures/LegacyWorkerClientProbe.java" \
            "${worker}/config/hazelcast-client.yaml" 5802 "${master}/config/v2.batch.config.template" 873103 \
            > "${dir}/released-worker-sdk.log" 2>&1
        local command
        for command in SUBMIT WAIT JOB_STATUS JOB_INFO LIST_STATUS; do
            grep -Fq "Handling forwarded SDK command ${command}" "${master}/logs/seatunnel-engine-master.log" \
                || fail "The upgraded coordinator did not receive the ${command} engine frame from the worker"
        done
    fi
    stop_process "${CURRENT_SERVER_PID}"
    CURRENT_SERVER_PID=""
    stop_process "${OLD_SERVER_PID}"
    OLD_SERVER_PID=""
    end_stage
}

main() {
    download_old_distribution

    stage "Extract distributions"
    local current_archive
    current_archive="$(find_current_distribution)"
    extract_distribution "${OLD_ARCHIVE}" "${OLD_DIST_DIR}"
    extract_distribution "${current_archive}" "${CURRENT_DIST_DIR}"
    end_stage

    install_old_release_connectors
    run_scenario
    if [ "${OLD_SEATUNNEL_VERSION}" = "3.1.0" ] && [ "${SCENARIO}" = "generic-fake-localfile" ]; then
        verify_persisted_job_recovery
        verify_mixed_members release-master-current-worker "${OLD_DIST_DIR}" "${CURRENT_DIST_DIR}"
        verify_mixed_members current-master-release-worker "${CURRENT_DIST_DIR}" "${OLD_DIST_DIR}"
        verify_mixed_members current-master-current-worker "${CURRENT_DIST_DIR}" "${CURRENT_DIST_DIR}"
    fi

    echo "Upgrade compatibility scenario passed: ${OLD_SEATUNNEL_VERSION} -> current dev (${SCENARIO})"
}

if [[ "${BASH_SOURCE[0]}" == "$0" ]]; then
    main "$@"
fi
