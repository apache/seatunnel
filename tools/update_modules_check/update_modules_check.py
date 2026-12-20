#!/usr/bin/env python3
#  Licensed to the Apache Software Foundation (ASF) under one or more
#  contributor license agreements.  See the NOTICE file distributed with
#  this work for additional information regarding copyright ownership.
#  The ASF licenses this file to You under the Apache License, Version 2.0
#  (the "License"); you may not use this file except in compliance with
#  the License.  You may obtain a copy of the License at
#
#     http://www.apache.org/licenses/LICENSE-2.0
#
#  Unless required by applicable law or agreed to in writing, software
#  distributed under the License is distributed on an "AS IS" BASIS,
#  WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
#  See the License for the specific language governing permissions and
#  limitations under the License.

import json
import sys
import zlib


# Selected from the module durations in GitHub Actions run 31611542978, where
# the resulting seven shards were estimated at 79.1-89.6 minutes. The stable
# hash keeps existing modules in the same shard when modules are added or removed,
# without maintaining per-module durations or assignments.
#
# Re-tune only when the module set or durations change enough to unbalance the
# shards. Export the latest per-module durations as {module: seconds}, evaluate
# candidate seeds by assigning each module with the crc32 expression below, and
# choose the seed that minimizes (maximum shard duration, shard-duration spread).
# Update test_historical_seed_assignments_are_preserved with the seed so an
# accidental reshuffle cannot silently change the CI matrix.
_FULL_CONNECTOR_IT_SHARD_SEED = "37709"

# Connector modules handled by jobs outside the shared connector shards. Add a
# module here only after its dedicated job handles API, engine, and direct changes
# to that module.
ALL_CONNECTORS_REQUIRED_DEDICATED_SHARD_MODULES = (
    "connector-jdbc-e2e",
    "connector-kafka-e2e",
    "connector-rocketmq-e2e",
    "connector-kudu-e2e",
    "connector-amazonsqs-e2e",
    "connector-google-pubsub-e2e",
    "connector-doris-e2e",
    "connector-paimon-e2e",
    "connector-cdc-oracle-e2e",
    "connector-file-local-e2e",
    "connector-file-sftp-e2e",
    "connector-redis-e2e",
    "connector-elasticsearch-e2e",
    "connector-cdc-mysql-e2e",
    "connector-iceberg-e2e",
    "connector-hbase-e2e",
    "connector-sensorsdata-e2e",
)

# These suites have dedicated jobs in backend.yml, but they are not listed by
# seatunnel-connector-v2-e2e's project.modules input.
ALL_CONNECTORS_OPTIONAL_DEDICATED_SHARD_MODULES = (
    "connector-seatunnel-e2e-base",
    "connector-console-seatunnel-e2e",
    "seatunnel-edge-agent-e2e",
    "seatunnel-resource-managers-e2e",
)

ALL_CONNECTORS_DEDICATED_SHARD_MODULES = (
    ALL_CONNECTORS_REQUIRED_DEDICATED_SHARD_MODULES
    + ALL_CONNECTORS_OPTIONAL_DEDICATED_SHARD_MODULES
)

# The JDBC aggregate is excluded from full shards because its dedicated part
# jobs own full runs, but direct JDBC changes still use the updated leaf shards.
_CONNECTOR_IT_MODULES_WITH_DEDICATED_JOB = set(
    ALL_CONNECTORS_REQUIRED_DEDICATED_SHARD_MODULES
) - {"connector-jdbc-e2e"}


# Paths that no other change filter in backend.yml covers, mapped to the module whose
# tests exercise them. These tests only run in the unit-test job.
STANDALONE_MODULE_PATHS = (
    ("seatunnel-trace/", "seatunnel-trace-analyzer"),
    ("seatunnel-e2e/seatunnel-core-e2e/", "seatunnel-starter-e2e"),
)


def _connector_fixed_shard(name, module, timeout, trigger=True, all_zeta=False, retry=False):
    shard = {"name": name, "kind": "fixed", "modules": ":" + module, "timeout": timeout}
    if trigger:
        shard["trigger_module"] = module
    if all_zeta:
        shard["all_zeta"] = "true"
    if retry:
        shard["retry"] = "true"
    return shard


def _connector_all_shard(index, timeout):
    return {
        "name": f"all-{index + 1}",
        "kind": "all",
        "index": index,
        "timeout": timeout,
        "all_zeta": "true",
    }


def _connector_updated_shard(index):
    return {
        "name": f"updated-part-{index + 1}",
        "kind": "updated",
        "index": index,
        "timeout": 300,
    }


# Single definition of the connector-it matrix shards in backend.yml, ordered
# by timeout descending so the longest legs are created first. kind=all shards
# re-derive their modules with build_sub_it_modules (index), kind=fixed runs
# modules directly, and kind=updated re-derives its modules with
# build_sub_update_it_modules (index). trigger_module is the it-modules token
# that selects a dedicated shard on a scoped change; all_zeta opts a leg into
# the RUN_ALL_CONTAINER/RUN_ZETA_CONTAINER filtering that the all-connectors,
# JDBC, Iceberg and HBase jobs used to set at job level.
CONNECTOR_IT_SHARDS = (
    *(_connector_updated_shard(index) for index in range(8)),
    _connector_fixed_shard("mysql-cdc", "connector-cdc-mysql-e2e", 240),
    _connector_fixed_shard("kafka", "connector-kafka-e2e", 210),
    _connector_fixed_shard("oracle-cdc", "connector-cdc-oracle-e2e", 210, retry=True),
    _connector_fixed_shard("redis", "connector-redis-e2e", 210),
    _connector_all_shard(2, 180),
    _connector_all_shard(3, 180),
    _connector_all_shard(6, 180),
    _connector_fixed_shard(
        "jdbc-ddl", "connector-jdbc-e2e-ddl", 180, trigger=False, all_zeta=True
    ),
    _connector_fixed_shard("elasticsearch", "connector-elasticsearch-e2e", 180),
    _connector_fixed_shard("doris", "connector-doris-e2e", 180),
    _connector_fixed_shard("paimon", "connector-paimon-e2e", 180),
    _connector_fixed_shard("sensorsdata", "connector-sensorsdata-e2e", 180),
    _connector_all_shard(0, 150),
    # all-2, all-5 and all-6 hit their 150 minute timeout on dev (#14024,
    # raised to 180 by #14029).
    _connector_all_shard(1, 180),
    _connector_all_shard(4, 180),
    _connector_all_shard(5, 180),
    _connector_fixed_shard(
        "jdbc-part-1", "connector-jdbc-e2e-part-1", 150, trigger=False, all_zeta=True
    ),
    _connector_fixed_shard(
        "iceberg", "connector-iceberg-e2e", 150, all_zeta=True
    ),
    _connector_fixed_shard("hbase", "connector-hbase-e2e", 150, all_zeta=True),
    _connector_fixed_shard("file-local", "connector-file-local-e2e", 150),
    *(
        _connector_fixed_shard(
            f"jdbc-part-{part}",
            f"connector-jdbc-e2e-part-{part}",
            120,
            trigger=False,
            all_zeta=True,
        )
        for part in range(2, 8)
    ),
    _connector_fixed_shard("amazonsqs", "connector-amazonsqs-e2e", 120),
    _connector_fixed_shard("google-pubsub", "connector-google-pubsub-e2e", 120),
    _connector_fixed_shard("rocketmq", "connector-rocketmq-e2e", 120),
    _connector_fixed_shard("file-sftp", "connector-file-sftp-e2e", 120),
    _connector_fixed_shard("kudu", "connector-kudu-e2e", 90),
)


def build_connector_it_legs(
    api, engine, it_modules, updated_shards, full_coverage=True
):
    """Expand the connector-it shards selected by the changes outputs.

    Full API/engine runs select every non-updated shard. Scoped runs select
    dedicated shards whose trigger_module is in it_modules and updated shards
    whose part token is in updated_shards. Each selected shard expands to one
    leg per JDK, so unselected shards never consume a runner.

    full_coverage is only true on the scheduled run. A push-triggered full run
    keeps the JDK 17 leg only, because the capped full matrix cannot finish
    between pushes, which cancel each other (cancel-in-progress); the nightly
    run keeps both JDKs. Scoped selections are only a few legs and always
    keep both JDKs.
    """
    full = api == "true" or engine == "true"
    java_versions = ("11", "17") if full_coverage or not full else ("17",)
    module_names = set(json.loads(it_modules)) if it_modules else set()
    shard_tokens = set(json.loads(updated_shards)) if updated_shards else set()
    legs = []
    for shard in CONNECTOR_IT_SHARDS:
        if full:
            selected = shard["kind"] != "updated"
        elif shard["kind"] == "updated":
            selected = shard["name"][len("updated-"):] in shard_tokens
        else:
            selected = shard.get("trigger_module") in module_names
        if selected:
            for java in java_versions:
                legs.append({**shard, "java": java})
    return legs


def get_connector_it_legs(api, engine, it_modules, updated_shards, full_coverage):
    print(
        json.dumps(
            build_connector_it_legs(
                api,
                engine,
                it_modules,
                updated_shards,
                full_coverage == "true",
            )
        )
    )


def build_standalone_modules(files):
    modules = []
    for file in json.loads(files):
        for path_prefix, module in STANDALONE_MODULE_PATHS:
            if file.startswith(path_prefix) and module not in modules:
                modules.append(module)
    return modules


def get_standalone_modules(files):
    print("".join("," + module for module in build_standalone_modules(files)))


def get_cv2_modules(files):
    get_modules(files, 1, "connector-", "seatunnel-connectors-v2")


def get_cv2_e2e_modules(files):
    get_modules(files, 2, "connector-", "seatunnel-connector-v2-e2e")


def get_engine_modules(files):
    # We don't run all connector e2e when engine module update
    print(",connector-seatunnel-e2e-base,connector-console-seatunnel-e2e")


def get_engine_e2e_modules(files):
    get_modules(files, 2, "connector-", "seatunnel-engine-e2e")


def get_modules(files, index, start_pre, root_module):
    update_files = json.loads(files)
    modules_name_set = set([])
    for file in update_files:
        names = file.split('/')
        module_name = names[index]
        if module_name.startswith(start_pre):
            modules_name_set.add(module_name)

        if len(names) > index + 1 and names[index + 1].startswith(start_pre):
            modules_name_set.add(names[index + 1])

    output_module = ""
    if len(modules_name_set) > 0:
        for module in modules_name_set:
            output_module = output_module + "," + module

    else:
        output_module = output_module + "," + root_module

    print(output_module)


def replace_comma_to_commacolon(modules_str):
    modules_str = modules_str.replace(",", ",:")
    modules_str = ":" + modules_str
    print(modules_str)


def modules_to_json(modules):
    return json.dumps(
        [module.lstrip(":") for module in modules.split(",") if module]
    )


def get_sub_modules(file):
    output = ""
    with open(file, 'r', encoding='utf-8') as f:
        for line in f.readlines():
            line = line.replace(" ", "")
            if line.startswith("<string>"):
                line = line.replace(" ", "").replace("<string>", "").replace("</string>", "").replace("\n", "")
                output = output + "," + line
    print(output)


def get_dependency_tree_includes(modules_str):
    modules = modules_str.split(',')
    output = ""
    for module in modules:
        output = ",org.apache.seatunnel:" + module + output

    output = output[1:len(output)]
    output = "-Dincludes=" + output
    print(output)


def get_final_it_modules(file):
    output = ""
    with open(file, 'r', encoding='utf-8') as f:
        for line in f.readlines():
            if line.startswith("org.apache.seatunnel"):
                con = line.split(":")
                # find all e2e modules
                if con[2] == "jar" and "-e2e" in con[1] and "transform" not in con[1]:
                    output = output + "," + ":" + con[1]
    output = output[1:len(output)]
    print(output)


def get_final_ut_modules(file):
    output = ""
    with open(file, 'r', encoding='utf-8') as f:
        for line in f.readlines():
            if line.startswith("org.apache.seatunnel"):
                con = line.split(":")
                # find all e2e modules
                if con[2] == "jar":
                    output = output + "," + ":" + con[1]

    output = output[1:len(output)]
    print(output)


def remove_deleted_modules(pl_modules, deleted_modules):
    pl_modules_arr = pl_modules.replace(":", "").split(",")
    deleted_modules_arr = deleted_modules.split(",")
    output = ""
    for module in pl_modules_arr:
        if deleted_modules_arr.count(module) == 0:
            output = output + ",:" + module

    output = output[1:len(output)]
    print(output)


def get_deleted_modules(files):
    update_files = json.loads(files)
    modules_name_set = set([])
    for file in update_files:
        names = file.split('/')
        module_name = names[len(names) - 2]
        modules_name_set.add(module_name)
    output_module = ""
    if len(modules_name_set) > 0:
        for module in modules_name_set:
            output_module = output_module + "," + module

    output_module = output_module[1:len(output_module)]
    print(output_module)


def _filter_shared_it_modules(modules, extra_exclusions=()):
    excluded_modules = _CONNECTOR_IT_MODULES_WITH_DEDICATED_JOB | set(
        extra_exclusions
    )
    return [
        module
        for module in dict.fromkeys(modules)
        if module and module not in excluded_modules
    ]


def filter_dedicated_shard_modules(modules, dedicated_modules, fail_on_missing):
    """Remove modules owned by dedicated jobs and optionally detect workflow drift."""
    module_set = set(modules)
    if fail_on_missing:
        missing_modules = [
            module for module in dedicated_modules if module not in module_set
        ]
        if missing_modules:
            raise ValueError(
                "Missing dedicated shard modules from all-connectors input: "
                + ",".join(missing_modules)
            )

    dedicated_modules_set = set(dedicated_modules)
    return [module for module in modules if module not in dedicated_modules_set]


def split_full_connector_it_modules(modules, total_num):
    if total_num <= 0:
        raise ValueError(f"total shard count must be positive, got {total_num}")

    shards = [[] for _ in range(total_num)]
    for module in sorted(set(modules)):
        shard_key = f"{_FULL_CONNECTOR_IT_SHARD_SEED}:{module}".encode("utf-8")
        shard = zlib.crc32(shard_key) % total_num
        shards[shard].append(module)
    return shards


def build_sub_it_modules(modules, total_num, current_num):
    """Build one stable full connector shard after applying ownership exclusions."""
    total_num = int(total_num)
    current_num = int(current_num)
    if total_num <= 0:
        raise ValueError(f"total shard count must be positive, got {total_num}")
    if not 0 <= current_num < total_num:
        raise ValueError(
            f"shard index {current_num} out of range [0, {total_num})"
        )

    modules_arr = [module for module in dict.fromkeys(modules.split(",")) if module]
    modules_arr = filter_dedicated_shard_modules(
        modules_arr, ALL_CONNECTORS_REQUIRED_DEDICATED_SHARD_MODULES, True
    )
    modules_arr = filter_dedicated_shard_modules(
        modules_arr, ALL_CONNECTORS_OPTIONAL_DEDICATED_SHARD_MODULES, False
    )
    shards = split_full_connector_it_modules(modules_arr, total_num)
    return ",".join(":" + module for module in shards[current_num])


def get_sub_it_modules(modules, total_num, current_num):
    print(build_sub_it_modules(modules, total_num, current_num))


def build_sub_update_it_modules(modules, total_num, current_num):
    final_modules = list()
    module_names = json.loads(modules)
    module_list = _filter_shared_it_modules(
        module_names,
        {
            "connector-seatunnel-e2e-base",
            "connector-console-seatunnel-e2e",
            "seatunnel-engine-k8s-e2e",
            "seatunnel-edge-agent-e2e",
            "seatunnel-resource-managers-e2e",
        },
    )
    for i, module in enumerate(module_list):
        if len(module) > 0 and i % int(total_num) == int(current_num):
            final_modules.append(":" + module)
    return final_modules


def get_sub_update_it_modules(modules, total_num, current_num):
    print(",".join(build_sub_update_it_modules(modules, total_num, current_num)))


def build_sub_update_it_shards(modules, total_num):
    """Return the 1-based updated-modules shards that have at least one module."""
    total_num = int(total_num)
    if total_num <= 0:
        raise ValueError(f"total shard count must be positive, got {total_num}")
    return [
        f"part-{current_num + 1}"
        for current_num in range(total_num)
        if build_sub_update_it_modules(modules, total_num, current_num)
    ]


def get_sub_update_it_shards(modules, total_num):
    print(json.dumps(build_sub_update_it_shards(modules, total_num)))


def main(argv):
    if argv[1] == "cv2":
        get_cv2_modules(argv[2])
    elif argv[1] == "cv2-e2e":
        get_cv2_e2e_modules(argv[2])
    elif argv[1] == "engine":
        get_engine_modules(argv[2])
    elif argv[1] == "standalone":
        get_standalone_modules(argv[2])
    elif argv[1] == "engine-e2e":
        get_engine_e2e_modules(argv[2])
    elif argv[1] == "tree":
        get_dependency_tree_includes(argv[2])
    elif argv[1] == "final_it":
        get_final_it_modules(argv[2])
    elif argv[1] == "final_ut":
        get_final_ut_modules(argv[2])
    elif argv[1] == "replace":
        replace_comma_to_commacolon(argv[2])
    elif argv[1] == "json":
        print(modules_to_json(argv[2]))
    elif argv[1] == "sub":
        get_sub_modules(argv[2])
    elif argv[1] == "delete":
        get_deleted_modules(argv[2])
    elif argv[1] == "rm":
        remove_deleted_modules(argv[2], argv[3])
    elif argv[1] == "sub_it_module":
        get_sub_it_modules(argv[2], argv[3], argv[4])
    elif argv[1] == "sub_update_it_module":
        get_sub_update_it_modules(argv[2], argv[3], argv[4])
    elif argv[1] == "sub_update_it_shards":
        get_sub_update_it_shards(argv[2], argv[3])
    elif argv[1] == "connector_it_legs":
        get_connector_it_legs(argv[2], argv[3], argv[4], argv[5], argv[6])


if __name__ == "__main__":
    main(sys.argv)
