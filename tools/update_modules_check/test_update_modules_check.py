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

"""Regression tests for connector E2E module sharding."""

import io
import json
import re
import unittest
from collections import Counter
from contextlib import redirect_stdout
from pathlib import Path

from update_modules_check import (
    ALL_CONNECTORS_DEDICATED_SHARD_MODULES,
    ALL_CONNECTORS_OPTIONAL_DEDICATED_SHARD_MODULES,
    ALL_CONNECTORS_REQUIRED_DEDICATED_SHARD_MODULES,
    CONNECTOR_IT_SHARDS,
    STANDALONE_MODULE_PATHS,
    build_connector_it_legs,
    build_standalone_modules,
    build_sub_it_modules,
    build_sub_update_it_modules,
    build_sub_update_it_shards,
    get_sub_it_modules,
    get_sub_update_it_modules,
    modules_to_json,
    split_full_connector_it_modules,
)


class ConnectorItShardingTest(unittest.TestCase):
    """Verify connector sharding remains stable as modules change."""

    @staticmethod
    def parse_modules(modules):
        return [module.lstrip(":") for module in modules.split(",") if module]

    @staticmethod
    def workflow_text():
        return (
            Path(__file__).resolve().parents[2] / ".github" / "workflows" / "backend.yml"
        ).read_text(encoding="utf-8")

    def job_block(self, job):
        match = re.search(
            rf"^  ({re.escape(job)}):\n(.*?)(?=^  \S|\Z)",
            self.workflow_text(),
            re.MULTILINE | re.DOTALL,
        )
        self.assertIsNotNone(match, f"job {job} missing from backend.yml")
        return match.group(0)

    def job_blocks(self):
        return {
            name: block
            for name, block in re.findall(
                r"^  ([A-Za-z0-9_-]+):\n(.*?)(?=^  \S|\Z)",
                self.workflow_text(),
                re.MULTILINE | re.DOTALL,
            )
        }

    def test_modules_to_json_preserves_exact_module_tokens(self) -> None:
        self.assertEqual(
            '["connector-kafka-e2e", "connector-iceberg-e2e"]',
            modules_to_json(":connector-kafka-e2e,:connector-iceberg-e2e"),
        )
        self.assertEqual("[]", modules_to_json(""))

    def test_module_outputs_use_json_empty_array(self) -> None:
        workflow = self.workflow_text()
        self.assertIn(
            "ut-modules: ${{ steps.ut-modules.outputs.modules || '[]' }}", workflow
        )
        self.assertIn(
            "it-modules: ${{ steps.it-modules.outputs.modules || '[]' }}", workflow
        )
        self.assertIn("(steps.ut-modules.outputs.modules || '[]') != '[]'", workflow)
        self.assertIn("if: needs.changes.outputs.run-unit-tests == 'true'", workflow)
        self.assertIn(
            "connector-it-legs: ${{ steps.connector-it-legs.outputs.legs || '[]' }}",
            workflow,
        )
        self.assertIn("needs.changes.outputs.connector-it-legs != '[]'", workflow)

    def test_every_module_is_assigned_once(self) -> None:
        modules = ["connector-a-e2e", "connector-b-e2e", "connector-c-e2e"]

        shards = split_full_connector_it_modules(modules, 7)

        assigned_modules = [module for shard in shards for module in shard]
        self.assertCountEqual(modules, assigned_modules)
        self.assertEqual(len(modules), len(assigned_modules))

    def test_unknown_module_does_not_reshuffle_existing_modules(self) -> None:
        modules = ["connector-a-e2e", "connector-b-e2e", "connector-c-e2e"]
        original_shards = split_full_connector_it_modules(modules, 7)

        shards_with_new_module = split_full_connector_it_modules(
            modules + ["new-connector-e2e"], 7
        )

        for original_shard, new_shard in zip(original_shards, shards_with_new_module):
            self.assertEqual(
                original_shard,
                [module for module in new_shard if module != "new-connector-e2e"],
            )

    def test_sharding_is_independent_of_module_order(self) -> None:
        modules = ["connector-a-e2e", "connector-b-e2e", "connector-c-e2e"]

        self.assertEqual(
            split_full_connector_it_modules(modules, 7),
            split_full_connector_it_modules(list(reversed(modules)), 7),
        )

    def test_historical_seed_assignments_are_preserved(self) -> None:
        modules = [
            "connector-file-hadoop-e2e",
            "connector-cdc-mongodb-e2e",
            "connector-clickhouse-e2e",
            "connector-typesense-e2e",
            "connector-file-ftp-e2e",
            "connector-databend-e2e",
            "connector-http-e2e",
        ]

        self.assertEqual(
            split_full_connector_it_modules(modules, 7),
            [
                ["connector-file-hadoop-e2e"],
                ["connector-cdc-mongodb-e2e"],
                ["connector-clickhouse-e2e"],
                ["connector-typesense-e2e"],
                ["connector-file-ftp-e2e"],
                ["connector-databend-e2e"],
                ["connector-http-e2e"],
            ],
        )

    def test_full_and_updated_paths_apply_their_ownership_rules(self) -> None:
        self.assertIn(
            "connector-google-pubsub-e2e",
            ALL_CONNECTORS_REQUIRED_DEDICATED_SHARD_MODULES,
        )
        connector_modules = [
            "connector-normal-e2e",
            *ALL_CONNECTORS_REQUIRED_DEDICATED_SHARD_MODULES,
            *ALL_CONNECTORS_OPTIONAL_DEDICATED_SHARD_MODULES,
            "connector-iceberg-hadoop3-e2e",
            "connector-iceberg-s3-e2e",
        ]
        updated_modules = connector_modules + [
            "seatunnel-engine-k8s-e2e",
        ]

        full_output = io.StringIO()
        with redirect_stdout(full_output):
            get_sub_it_modules("," + ",".join(connector_modules), 1, 0)
        self.assertEqual(
            full_output.getvalue(),
            ":connector-iceberg-hadoop3-e2e,"
            ":connector-iceberg-s3-e2e,"
            ":connector-normal-e2e\n",
        )

        updated_output = io.StringIO()
        with redirect_stdout(updated_output):
            get_sub_update_it_modules(
                modules_to_json(":" + ",:".join(updated_modules)), 1, 0
            )
        self.assertEqual(
            updated_output.getvalue(),
            ":connector-normal-e2e,"
            ":connector-jdbc-e2e,"
            ":connector-iceberg-hadoop3-e2e,"
            ":connector-iceberg-s3-e2e\n",
        )

    def test_regular_shards_keep_only_remaining_modules_once(self) -> None:
        expected_modules = {
            "connector-assert-e2e",
            "connector-cdc-sqlserver-e2e",
            "connector-http-e2e",
        }
        modules = ",".join(
            ["", *sorted(expected_modules), *ALL_CONNECTORS_DEDICATED_SHARD_MODULES]
        )

        shard_outputs = [build_sub_it_modules(modules, 7, shard) for shard in range(7)]
        shard_modules = [self.parse_modules(output) for output in shard_outputs]
        combined_counter = Counter(
            module for output_modules in shard_modules for module in output_modules
        )

        self.assertEqual(expected_modules, set(combined_counter))
        self.assertEqual(Counter(expected_modules), combined_counter)
        self.assertTrue(
            set(ALL_CONNECTORS_DEDICATED_SHARD_MODULES).isdisjoint(set(combined_counter))
        )

    def test_regular_shards_fail_fast_when_dedicated_modules_disappear(self) -> None:
        modules = ",".join(
            [
                "",
                "connector-assert-e2e",
                *[
                    module
                    for module in ALL_CONNECTORS_REQUIRED_DEDICATED_SHARD_MODULES
                    if module != "connector-elasticsearch-e2e"
                ],
            ]
        )

        with self.assertRaisesRegex(ValueError, "connector-elasticsearch-e2e"):
            build_sub_it_modules(modules, 7, 0)

    def test_regular_shards_allow_optional_dedicated_modules_to_be_absent(
        self,
    ) -> None:
        modules = ",".join(
            ["", "connector-assert-e2e", *ALL_CONNECTORS_REQUIRED_DEDICATED_SHARD_MODULES]
        )

        shard_outputs = [build_sub_it_modules(modules, 7, shard) for shard in range(7)]
        combined_modules = {
            module
            for output in shard_outputs
            for module in self.parse_modules(output)
        }

        self.assertEqual({"connector-assert-e2e"}, combined_modules)

    def test_workflow_keeps_dedicated_jobs_for_excluded_modules(self) -> None:
        workflow_modules = self.workflow_pl_modules()

        expected_workflow_modules = set(ALL_CONNECTORS_DEDICATED_SHARD_MODULES)
        expected_workflow_modules.remove("connector-jdbc-e2e")
        expected_workflow_modules.update(
            {
                "connector-jdbc-e2e-part-1",
                "connector-jdbc-e2e-part-2",
                "connector-jdbc-e2e-part-3",
                "connector-jdbc-e2e-part-4",
                "connector-jdbc-e2e-part-5",
                "connector-jdbc-e2e-part-6",
                "connector-jdbc-e2e-part-7",
                "connector-jdbc-e2e-ddl",
            }
        )

        self.assertFalse(
            expected_workflow_modules - workflow_modules,
            f"Missing dedicated workflow modules: {sorted(expected_workflow_modules - workflow_modules)}",
        )

    def test_dedicated_job_conditions_match_json_module_tokens(self) -> None:
        workflow = self.workflow_text()
        connector_block = self.job_block("connector-it")
        # Dedicated connector shards are selected in the changes job: their
        # trigger_module tokens are matched against the it-modules output by
        # connector_it_legs, and only the selected legs reach the matrix.
        self.assertIn("connector_it_legs", workflow)
        self.assertIn(
            "matrix: ${{ fromJSON(needs.changes.outputs.connector-it-legs) }}",
            connector_block,
        )
        triggers = {
            shard["trigger_module"]
            for shard in CONNECTOR_IT_SHARDS
            if "trigger_module" in shard
        }
        for module in sorted(
            set(ALL_CONNECTORS_REQUIRED_DEDICATED_SHARD_MODULES)
            - {"connector-jdbc-e2e"}
        ):
            with self.subTest(module=module):
                self.assertIn(module, triggers)
        # The non-connector jobs keep their job-level contains() conditions.
        for module in (
            "seatunnel-edge-agent-e2e",
            "seatunnel-engine-k8s-e2e",
            "seatunnel-resource-managers-e2e",
        ):
            with self.subTest(module=module):
                self.assertIn(
                    "contains(fromJSON(needs.changes.outputs.it-modules), "
                    f"'{module}')",
                    workflow,
                )

    def test_updated_shards_list_only_shards_with_modules(self) -> None:
        # A single changed connector used to start all 8 shard jobs on 2 JDKs.
        self.assertEqual(
            ["part-1"],
            build_sub_update_it_shards(
                modules_to_json(":connector-cassandra-e2e,:connector-cassandra-e2e"), 8
            ),
        )
        self.assertEqual(
            ["part-1", "part-2", "part-3"],
            build_sub_update_it_shards(
                modules_to_json(":connector-a-e2e,:connector-b-e2e,:connector-c-e2e"),
                8,
            ),
        )
        # Modules owned by dedicated jobs leave every shared shard empty.
        self.assertEqual(
            [],
            build_sub_update_it_shards(
                modules_to_json(
                    ":connector-kafka-e2e,:seatunnel-engine-k8s-e2e,"
                    ":connector-seatunnel-e2e-base,:connector-console-seatunnel-e2e"
                ),
                8,
            ),
        )
        self.assertEqual([], build_sub_update_it_shards("[]", 8))
        many_modules = [f"connector-m{i}-e2e" for i in range(11)]
        self.assertEqual(
            [f"part-{i}" for i in range(1, 9)],
            build_sub_update_it_shards(json.dumps(many_modules), 8),
        )

    def test_updated_shards_agree_with_per_shard_modules(self) -> None:
        modules = modules_to_json(
            ":connector-a-e2e,:connector-kafka-e2e,:connector-b-e2e,"
            ":connector-jdbc-e2e,:seatunnel-engine-k8s-e2e,:connector-c-e2e"
        )
        shards = build_sub_update_it_shards(modules, 8)
        for current_num in range(8):
            with self.subTest(current_num=current_num):
                self.assertEqual(
                    f"part-{current_num + 1}" in shards,
                    bool(build_sub_update_it_modules(modules, 8, current_num)),
                )

    def test_updated_shards_reject_non_positive_shard_count(self) -> None:
        with self.assertRaisesRegex(
            ValueError, "total shard count must be positive, got 0"
        ):
            build_sub_update_it_shards("[]", 0)

    def test_updated_module_jobs_are_gated_on_their_shard(self) -> None:
        workflow = self.workflow_text()
        job = self.job_block("connector-it")
        self.assertTrue(
            'sub_update_it_shards "$IT_MODULES" 8' in workflow,
            "changes job must compute the non-empty updated-modules shards",
        )
        # Updated shards are selected in the changes job from the
        # updated-it-shards output; only the selected legs reach the matrix,
        # and the run step derives that shard's modules by index.
        self.assertNotIn("updated-modules-integration-test-part-", workflow)
        self.assertIn("steps.updated-it-shards.outputs.shards", workflow)
        self.assertIn(
            'sub_update_it_module "$IT_MODULES" 8 ${{ matrix.index }}', job
        )
        legs = build_connector_it_legs(
            "false", "false", '["connector-a-e2e"]', '["part-1"]'
        )
        self.assertEqual(["updated-part-1"], [leg["name"] for leg in legs[:1]])
        self.assertEqual(2, len(legs))
        self.assertEqual(
            {part - 1 for part in range(1, 9)},
            {
                shard["index"]
                for shard in CONNECTOR_IT_SHARDS
                if shard["kind"] == "updated"
            },
        )

    def test_connector_it_legs_cover_one_connector_and_full_runs(self) -> None:
        job = self.job_block("connector-it")
        self.assertIn("fail-fast: false", job)
        self.assertIn(
            "matrix: ${{ fromJSON(needs.changes.outputs.connector-it-legs) }}", job
        )
        self.assertIn("timeout-minutes: ${{ matrix.timeout }}", job)
        self.assertEqual(39, len({shard["name"] for shard in CONNECTOR_IT_SHARDS}))

        full = build_connector_it_legs("true", "false", "[]", "[]")
        self.assertEqual(full, build_connector_it_legs("false", "true", "[]", "[]"))
        self.assertEqual(62, len(full))
        # Push-triggered full runs keep one JDK only; the capped full matrix
        # cannot finish between cancelling pushes. The scheduled run keeps both.
        push_full = build_connector_it_legs("true", "false", "[]", "[]", False)
        self.assertEqual(31, len(push_full))
        self.assertEqual({"17"}, {leg["java"] for leg in push_full})
        self.assertEqual(
            62, len(build_connector_it_legs("true", "false", "[]", "[]", True))
        )
        # Scoped selections are only a few legs and keep both JDKs.
        self.assertEqual(
            {("kafka", "11"), ("kafka", "17")},
            {
                (leg["name"], leg["java"])
                for leg in build_connector_it_legs(
                    "false", "false", '["connector-kafka-e2e"]', "[]", False
                )
            },
        )
        self.assertEqual(
            {"all": 7, "fixed": 24},
            Counter(leg["kind"] for leg in full if leg["java"] == "11"),
        )
        self.assertEqual(62, len({(leg["name"], leg["java"]) for leg in full}))
        full_by_leg = {(leg["name"], leg["java"]): leg for leg in full}
        self.assertEqual(240, full_by_leg[("mysql-cdc", "11")]["timeout"])
        # all-2, all-5 and all-6 hit 150 minutes on dev (#14024) and were
        # raised to 180 by #14029.
        for shard in ("all-2", "all-5", "all-6"):
            with self.subTest(shard=shard):
                self.assertEqual(180, full_by_leg[(shard, "11")]["timeout"])
        self.assertEqual("true", full_by_leg[("oracle-cdc", "17")].get("retry"))
        self.assertEqual("true", full_by_leg[("all-1", "11")].get("all_zeta"))
        self.assertEqual("true", full_by_leg[("jdbc-part-1", "11")].get("all_zeta"))
        self.assertNotIn("all_zeta", full_by_leg[("kafka", "11")])

        one = build_connector_it_legs(
            "false", "false", '["connector-kafka-e2e"]', "[]"
        )
        self.assertEqual(
            [("kafka", "11"), ("kafka", "17")],
            [(leg["name"], leg["java"]) for leg in one],
        )
        updated = build_connector_it_legs(
            "false", "false", '["connector-a-e2e"]', '["part-2"]'
        )
        self.assertEqual(
            {("updated-part-2", "11"), ("updated-part-2", "17")},
            {(leg["name"], leg["java"]) for leg in updated},
        )
        self.assertEqual(
            [], build_connector_it_legs("false", "false", "[]", "[]")
        )
        # Modules owned by other jobs select no connector legs, and the JDBC
        # shards have no scoped trigger of their own.
        self.assertEqual(
            [],
            build_connector_it_legs(
                "false", "false", '["seatunnel-engine-k8s-e2e"]', "[]"
            ),
        )
        self.assertEqual(
            [],
            build_connector_it_legs(
                "false", "false", '["connector-jdbc-e2e-part-1"]', "[]"
            ),
        )

    def matrix_caps(self):
        # Returns the cap that applies on apache/seatunnel. connector-it caps
        # forks higher with an expression, because forks do not share the ASF
        # runner pool.
        caps = {}
        for name, block in self.job_blocks().items():
            if "matrix:" not in block:
                continue
            match = re.search(r"max-parallel: (.+)", block)
            if not match:
                caps[name] = None
                continue
            value = match.group(1).strip()
            expression = re.fullmatch(
                r"\$\{\{ github\.repository == 'apache/seatunnel' && (\d+) \|\| (\d+) \}\}",
                value,
            )
            if expression:
                caps[name] = int(expression.group(1))
            elif value.isdigit():
                caps[name] = int(value)
            else:
                caps[name] = None
        return caps

    def test_every_matrix_job_is_capped(self) -> None:
        for name, cap in sorted(self.matrix_caps().items()):
            with self.subTest(job=name):
                self.assertIsNotNone(
                    cap, f"{name} expands a matrix without max-parallel"
                )

    def test_workflow_concurrency_budget(self) -> None:
        # ASF GitHub Actions policy: at most 20 concurrent jobs in a workflow,
        # 15 recommended across matrices. The binding wave is the set of jobs
        # that need sanity-check: every such job becomes eligible together.
        blocks = self.job_blocks()
        caps = self.matrix_caps()
        singletons = 0
        matrix_total = 0
        for name, block in blocks.items():
            needs = re.search(r"needs: \[([^\]]*)\]", block)
            if not needs or "sanity-check" not in needs.group(1):
                continue
            if name in caps:
                matrix_total += caps[name]
            else:
                singletons += 1
        self.assertLessEqual(matrix_total, 15)
        self.assertLessEqual(singletons + matrix_total, 20)
        self.assertEqual(4, caps["connector-it"])
        self.assertIn(
            "max-parallel: ${{ github.repository == 'apache/seatunnel' && 4 || 20 }}",
            self.workflow_text(),
            "fork connector runs must not be capped to the ASF pool limit",
        )

    def test_failed_connector_leg_still_blocks_build(self) -> None:
        job = self.job_block("connector-it")
        # update_build_status.yml derives the Build check from the job
        # conclusions of its blocking jobs, so a failed matrix leg fails
        # Build exactly when the job has no continue-on-error escape and is
        # not listed as non-blocking there.
        self.assertNotIn("continue-on-error", job)
        status_workflow = (
            Path(__file__).resolve().parents[2]
            / ".github"
            / "workflows"
            / "update_build_status.yml"
        ).read_text(encoding="utf-8")
        self.assertIn("NON_BLOCKING_JOB_NAMES = ['Run / Dead links']", status_workflow)

    def test_full_shard_rejects_non_positive_shard_count(self) -> None:
        with self.assertRaisesRegex(
            ValueError, "total shard count must be positive, got 0"
        ):
            build_sub_it_modules("connector-normal-e2e", 0, 0)

    def test_full_shard_rejects_out_of_range_index(self) -> None:
        for current_num in (-1, 7):
            with self.subTest(current_num=current_num):
                with self.assertRaisesRegex(
                    ValueError,
                    f"shard index {current_num} out of range \\[0, 7\\)",
                ):
                    build_sub_it_modules("connector-normal-e2e", 7, current_num)

    @staticmethod
    def repo_root():
        return Path(__file__).resolve().parents[2]

    @staticmethod
    def pom_artifact_id(pom):
        text = re.sub(r"<parent>.*?</parent>", "", pom.read_text(encoding="utf-8"), flags=re.S)
        return re.search(r"<artifactId>([^<]+)</artifactId>", text).group(1)

    def workflow_pl_modules(self):
        modules = set()
        for pl in re.findall(
            r"(?:-pl\s+|^\s+modules: ')(:[A-Za-z0-9._-]+(?:,:[A-Za-z0-9._-]+)*)",
            self.workflow_text(),
            re.MULTILINE,
        ):
            modules.update(module.lstrip(":") for module in pl.split(",") if module)
        # Fixed connector-it shard modules are defined in update_modules_check.
        modules.update(
            shard["modules"].lstrip(":")
            for shard in CONNECTOR_IT_SHARDS
            if "modules" in shard
        )
        return modules

    def test_standalone_paths_map_to_their_test_modules(self) -> None:
        self.assertEqual(
            ["seatunnel-trace-analyzer", "seatunnel-starter-e2e"],
            build_standalone_modules(
                json.dumps(
                    [
                        "seatunnel-trace/seatunnel-trace-analyzer/src/main/java/A.java",
                        "seatunnel-trace/pom.xml",
                        "seatunnel-e2e/seatunnel-core-e2e/seatunnel-starter-e2e/pom.xml",
                    ]
                )
            ),
        )
        self.assertEqual([], build_standalone_modules("[]"))

    def test_standalone_modules_exist_and_match_workflow_filter(self) -> None:
        workflow = self.workflow_text()
        filter_line = next(
            line for line in workflow.splitlines() if line.strip().startswith("standalone_files=")
        )
        self.assertEqual(
            [prefix + "**" for prefix, _ in STANDALONE_MODULE_PATHS],
            re.findall(r'"([^"]+)"', filter_line),
        )
        for path_prefix, module in STANDALONE_MODULE_PATHS:
            with self.subTest(module=module):
                poms = [
                    pom
                    for pom in (self.repo_root() / path_prefix).rglob("pom.xml")
                    if "target" not in pom.parts
                ]
                self.assertIn(module, {self.pom_artifact_id(pom) for pom in poms})

    def test_engine_changes_run_the_k8s_integration_test(self) -> None:
        job = re.search(
            r"^  engine-k8s-it:\n(.*?)(?=^  \S)", self.workflow_text(), re.M | re.S
        ).group(1)
        self.assertTrue(
            "needs.changes.outputs.engine == 'true'" in job,
            "engine-k8s-it must run for engine changes",
        )

    def test_every_non_connector_e2e_it_module_has_a_workflow_job(self) -> None:
        e2e_root = self.repo_root() / "seatunnel-e2e"
        workflow_modules = self.workflow_pl_modules()
        for pom in sorted(e2e_root.rglob("pom.xml")):
            relative = pom.relative_to(e2e_root).parts
            if relative[0] in ("seatunnel-connector-v2-e2e", "seatunnel-e2e-common") or "target" in relative:
                continue
            test_root = pom.parent / "src" / "test" / "java"
            if not test_root.is_dir() or not any(test_root.rglob("*IT.java")):
                continue
            module = self.pom_artifact_id(pom)
            with self.subTest(module=module):
                self.assertIn(module, workflow_modules)

if __name__ == "__main__":
    unittest.main()
