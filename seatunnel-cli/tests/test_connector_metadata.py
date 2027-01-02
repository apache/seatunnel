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

import unittest
from unittest.mock import patch

from seatunnel_cli import connectors, skills
from seatunnel_cli.skills import PipelineSlot, SkillExecutor, StructuredPlan


def _runtime_transform_entry():
    return {
        "name": "Sql",
        "type": "transform",
        "required": [
            {
                "key": "query",
                "type": "string",
                "defaultValue": None,
                "description": "SQL query",
                "category": "absolutely_required",
            }
        ],
        "optional": [],
        "conditionRules": [],
        "valueConstraints": [
            {
                "expression": "query must not be blank",
                "conditionTree": {
                    "key": "query",
                    "expectValue": "must not be blank",
                    "compareOperator": "extension",
                    "conditionOperator": "EXTENSION",
                    "conditionOperatorCategory": "EXTENSION",
                },
            }
        ],
    }


def _api_transform_response():
    return {
        "pluginName": "Sql",
        "pluginType": "transform",
        "optionRule": {
            "requiredOptions": [
                {
                    "ruleType": "absolutely_required",
                    "options": [
                        {
                            "key": "query",
                            "type": "java.lang.String",
                            "defaultValue": None,
                            "description": "SQL query",
                        }
                    ],
                }
            ],
            "optionalOptions": [],
            "conditionRules": [],
            "valueConstraints": [
                {
                    "expression": "query must not be blank",
                    "conditionTree": {
                        "option": {"key": "query"},
                        "expectValue": "must not be blank",
                        "compareOperator": "extension",
                        "conditionOperator": "EXTENSION",
                        "conditionOperatorCategory": "EXTENSION",
                    },
                }
            ],
        },
    }


def _jdbc_api():
    required = [
        {"key": "url", "type": "java.lang.String"},
        {
            "key": "schema_save_mode",
            "type": "org.apache.seatunnel.api.sink.SchemaSaveMode",
            "defaultValue": "CREATE_SCHEMA_WHEN_NOT_EXIST",
        },
    ]
    conditional = [{"key": "query", "type": "java.lang.String"}]
    return {
        "pluginName": "Jdbc",
        "pluginType": "sink",
        "optionRule": {
            "requiredOptions": [
                {"ruleType": "ABSOLUTELY_REQUIRED", "options": required},
                {"ruleType": "CONDITIONAL", "options": conditional},
            ]
        },
    }


class ConnectorMetadataSyncTest(unittest.TestCase):
    def test_collect_required_options_from_runtime_api(self):
        with patch.object(connectors, "_fetch_option_rules", return_value=_jdbc_api()):
            required = skills._collect_required_options("Jdbc", "sink")

        self.assertEqual([opt["key"] for opt in required], ["url"])

    def test_api_response_preserves_value_constraints(self):
        detail = connectors._api_response_to_detail(_api_transform_response())

        self.assertEqual(
            detail["value_constraints"],
            [
                {
                    "expression": "query must not be blank",
                    "key": "query",
                    "expect": "must not be blank",
                    "operator": "extension",
                    "condition_operator": "EXTENSION",
                }
            ],
        )

    def test_runtime_metadata_preserves_value_constraints(self):
        detail = connectors._runtime_metadata_to_detail(_runtime_transform_entry())

        self.assertEqual(detail["value_constraints"][0]["key"], "query")
        self.assertEqual(detail["value_constraints"][0]["operator"], "extension")
        self.assertEqual(detail["value_constraints"][0]["expect"], "must not be blank")

    def test_prompt_includes_value_constraints(self):
        detail = connectors._runtime_metadata_to_detail(_runtime_transform_entry())

        prompt = connectors.format_metadata_for_prompt(detail, "Sql", "transform")

        self.assertIn("Value Constraints", prompt)
        self.assertIn("`query` must not be blank", prompt)
        self.assertNotIn("`query` extension must not be blank", prompt)

    def test_value_constraint_tolerates_missing_or_malformed_condition_tree(self):
        constraints = [
            {"expression": "query must not be blank"},
            {"expression": "query must not be blank", "conditionTree": None},
            {
                "expression": "query must not be blank",
                "conditionTree": ["not", "a", "dict"],
            },
        ]

        for constraint in constraints:
            with self.subTest(constraint=constraint):
                self.assertEqual(
                    connectors._value_constraint_to_dict(constraint),
                    {"expression": "query must not be blank"},
                )

    def test_value_constraint_formats_complex_expect_value_as_json(self):
        constraint = connectors._value_constraint_to_dict(
            {
                "expression": "mode should be in the allowed list",
                "conditionTree": {
                    "key": "mode",
                    "expectValue": ["batch", "streaming"],
                    "compareOperator": "in",
                },
            }
        )

        self.assertEqual(
            connectors._format_value_constraint(constraint),
            '- `mode` in ["batch", "streaming"] (mode should be in the allowed list)',
        )

    def test_connector_detail_can_fetch_transform_metadata_from_runtime_api(self):
        calls = []

        def fake_fetch(plugin_type, plugin_name):
            calls.append((plugin_type, plugin_name))
            if plugin_type == "transform" and plugin_name == "Sql":
                return _api_transform_response()
            return None

        with patch.object(connectors, "_fetch_option_rules", side_effect=fake_fetch):
            with patch.object(connectors, "_load_runtime_metadata", return_value={}):
                detail = connectors.get_connector_detail(
                    "Sql", connector_type="transform"
                )

        self.assertEqual(calls, [("transform", "Sql")])
        self.assertIn("[source: runtime API]", detail)
        self.assertIn("Types: transform", detail)
        self.assertIn("Value Constraints", detail)

    def test_connector_detail_queries_transform_when_type_is_not_specified(self):
        calls = []

        def fake_fetch(plugin_type, plugin_name):
            calls.append((plugin_type, plugin_name))
            if plugin_type == "transform" and plugin_name == "Sql":
                return _api_transform_response()
            return None

        with patch.object(connectors, "_fetch_option_rules", side_effect=fake_fetch):
            detail = connectors.get_connector_detail("Sql")

        self.assertEqual(
            calls,
            [("source", "Sql"), ("sink", "Sql"), ("transform", "Sql")],
        )
        self.assertIn("Types: transform", detail)

    def test_list_connector_names_includes_runtime_transforms(self):
        runtime_meta = {
            "source:FakeSource": {"name": "FakeSource", "type": "source"},
            "sink:Console": {"name": "Console", "type": "sink"},
            "transform:DataValidator": {"name": "DataValidator", "type": "transform"},
        }

        with patch.object(
            connectors, "_load_runtime_metadata", return_value=runtime_meta
        ):
            names = connectors.list_connector_names()

        self.assertIn("DataValidator", names["transforms"])
        self.assertIn("Sql", names["transforms"])

    def test_skill_executor_fetches_transform_metadata_from_plan(self):
        plan = StructuredPlan(
            pipelines=[
                PipelineSlot(
                    "pipeline_1",
                    source_connector="FakeSource",
                    sink_connector="Console",
                    transform="Sql",
                )
            ]
        )
        executor = SkillExecutor(plan, skills=[])
        calls = []

        def fake_fetch(name, connector_type):
            calls.append((name, connector_type))
            return {
                "name": name,
                "required": [],
                "optional": [],
                "conditional": [],
                "source": "test",
            }

        with patch(
            "seatunnel_cli.connectors.fetch_connector_metadata", side_effect=fake_fetch
        ):
            metadata = executor.fetch_all_metadata(lambda *_args: None)

        self.assertEqual(
            calls,
            [
                ("FakeSource", "source"),
                ("Console", "sink"),
                ("Sql", "transform"),
            ],
        )
        self.assertIn("### Sql (TRANSFORM)", metadata)

    def _fetch_targets_for_transform(self, transform):
        """Return the (name, type) metadata lookups a plan's transform causes."""
        plan = StructuredPlan(
            pipelines=[
                PipelineSlot(
                    "pipeline_1",
                    source_connector="FakeSource",
                    sink_connector="Console",
                    transform=transform,
                )
            ]
        )
        executor = SkillExecutor(plan, skills=[])
        calls = []

        def fake_fetch(name, connector_type):
            calls.append((name, connector_type))
            return {
                "name": name,
                "required": [],
                "optional": [],
                "conditional": [],
                "source": "test",
            }

        with patch(
            "seatunnel_cli.connectors.fetch_connector_metadata", side_effect=fake_fetch
        ):
            executor.fetch_all_metadata(lambda *_args: None)
        return calls

    def test_every_transform_in_a_list_gets_its_own_metadata_lookup(self):
        """A list used to be stringified into one unmatchable plugin name.

        `str(["Sql", "FieldMapper"])` became the name `"['Sql', 'FieldMapper']"`,
        so the whole pipeline got no transform option rules at all.
        """
        self.assertEqual(
            self._fetch_targets_for_transform(["Sql", "FieldMapper"]),
            [
                ("FakeSource", "source"),
                ("Console", "sink"),
                ("Sql", "transform"),
                ("FieldMapper", "transform"),
            ],
        )

    def test_a_list_of_transform_objects_resolves_each_connector(self):
        self.assertEqual(
            self._fetch_targets_for_transform(
                [{"connector": "Sql"}, {"connector": "FieldMapper", "reason": "rename"}]
            ),
            [
                ("FakeSource", "source"),
                ("Console", "sink"),
                ("Sql", "transform"),
                ("FieldMapper", "transform"),
            ],
        )

    def test_a_single_transform_object_still_resolves(self):
        self.assertEqual(
            self._fetch_targets_for_transform({"connector": "Sql", "query": "select 1"}),
            [("FakeSource", "source"), ("Console", "sink"), ("Sql", "transform")],
        )

    def test_an_empty_transform_list_adds_no_lookup(self):
        self.assertEqual(
            self._fetch_targets_for_transform([]),
            [("FakeSource", "source"), ("Console", "sink")],
        )

    def test_pipeline_prompt_names_each_transform_instead_of_a_python_repr(self):
        plan = StructuredPlan(
            pipelines=[
                PipelineSlot(
                    "pipeline_1",
                    source_connector="FakeSource",
                    sink_connector="Console",
                    transform=["Sql", "FieldMapper"],
                )
            ]
        )
        executor = SkillExecutor(plan, skills=[])

        prompt = executor.build_enriched_prompt("filter and rename", lambda *_args: None)

        self.assertIn("- Transform: Sql, FieldMapper", prompt)
        self.assertNotIn("['Sql', 'FieldMapper']", prompt)

    def test_skill_executor_fill_and_check_includes_transform_required_options(self):
        plan = StructuredPlan(
            pipelines=[
                PipelineSlot(
                    "pipeline_1",
                    source_connector="FakeSource",
                    sink_connector="Console",
                    transform={"connector": "Sql"},
                )
            ]
        )
        executor = SkillExecutor(plan, skills=[])
        collect_calls = []

        def fake_collect(connector, connector_type):
            collect_calls.append((connector, connector_type))
            if connector_type == "transform":
                return [
                    {
                        "key": "query",
                        "type": "string",
                        "description": "SQL query",
                        "connector": connector,
                        "connector_type": connector_type,
                    }
                ]
            return []

        with patch(
            "seatunnel_cli.skills._collect_required_options", side_effect=fake_collect
        ):
            with patch(
                "seatunnel_cli.skills.llm_check_missing_info",
                return_value=["Please provide query"],
            ) as check_missing:
                missing = executor.fill_and_check(
                    "Filter rows with a SQL transform", client=object()
                )

        self.assertEqual(
            collect_calls,
            [
                ("FakeSource", "source"),
                ("Console", "sink"),
                ("Sql", "transform"),
            ],
        )
        self.assertEqual(missing, ["Please provide query"])
        required_options = check_missing.call_args[0][2]
        self.assertEqual(required_options[0]["key"], "query")
        self.assertEqual(required_options[0]["connector_type"], "transform")

    def test_missing_runtime_metadata_logs_warning_with_remediation(self):
        """A missing connector_metadata.json must be visible at WARNING level, not DEBUG."""
        original = connectors._RUNTIME_METADATA
        connectors._RUNTIME_METADATA = None
        try:
            with patch.object(connectors, "_get_runtime_metadata_paths", return_value=[]):
                with self.assertLogs("seatunnel_cli.connectors", level="WARNING") as captured:
                    loaded = connectors._load_runtime_metadata()
        finally:
            connectors._RUNTIME_METADATA = original

        self.assertEqual(loaded, {})
        self.assertTrue(
            any("connector_metadata.json" in line and "--export-metadata" in line for line in captured.output),
            captured.output,
        )

    def test_connector_detail_does_not_suggest_queried_name_when_metadata_missing(self):
        """Without metadata, a known connector name gets the remediation hint, not 'Did you mean: Doris?'."""
        with patch.object(connectors, "_fetch_option_rules", return_value=None):
            with patch.object(connectors, "_load_runtime_metadata", return_value={}):
                with patch.object(connectors, "route_by_keyword", return_value=["Doris"]):
                    detail = connectors.get_connector_detail("Doris")

        self.assertIsNotNone(detail)
        self.assertNotIn("Did you mean", detail)
        self.assertIn("known connector", detail)
        self.assertIn("--export-metadata", detail)

    def test_connector_detail_does_not_suggest_export_for_wrong_type(self):
        metadata = {"sink:Doris": {"type": "sink", "name": "Doris"}}
        with patch.object(connectors, "_fetch_option_rules", return_value=None):
            with patch.object(
                connectors, "_load_runtime_metadata", return_value=metadata
            ):
                detail = connectors.get_connector_detail(
                    "Doris", connector_type="transform"
                )

        self.assertIn("Connector 'Doris' not found", detail)
        self.assertNotIn("--export-metadata", detail)
        self.assertNotIn("Did you mean", detail)

    def test_exact_static_name_precedes_related_keyword_suggestions(self):
        with patch.object(connectors, "_fetch_option_rules", return_value=None):
            with patch.object(connectors, "_load_runtime_metadata", return_value={}):
                detail = connectors.get_connector_detail("S3File")

        self.assertIn("--export-metadata", detail)
        self.assertNotIn("S3Redshift", detail)

    def test_registered_name_takes_priority_over_a_related_alias(self):
        registry = "seatunnel.sink.ClickhouseFile = connector-clickhouse"
        with patch.object(connectors, "_fetch_option_rules", return_value=None):
            with patch.object(connectors, "_load_runtime_metadata", return_value={}):
                with patch.object(connectors.Path, "read_text", return_value=registry):
                    detail = connectors.get_connector_detail("ClickhouseFile", "sink")
        self.assertIn("--export-metadata", detail)
        self.assertNotIn("Did you mean", detail)

    def test_offline_typo_suggests_a_close_static_name_without_registry(self):
        with patch.object(connectors, "_fetch_option_rules", return_value=None):
            with patch.object(connectors, "_load_runtime_metadata", return_value={}):
                with patch.object(
                    connectors.Path, "read_text", side_effect=FileNotFoundError
                ):
                    detail = connectors.get_connector_detail("Dorix")
        self.assertIn("Did you mean: Doris", detail)
        self.assertNotIn("--export-metadata", detail)

    def test_partial_static_name_suggests_matching_connectors_once(self):
        with patch.object(connectors, "_fetch_option_rules", return_value=None):
            with patch.object(connectors, "_load_runtime_metadata", return_value={}):
                detail = connectors.get_connector_detail("File")

        self.assertIn("Did you mean", detail)
        self.assertEqual(detail.count("LocalFile"), 1)
        self.assertEqual(detail.count("S3File"), 1)
        self.assertNotIn("--export-metadata", detail)

    def test_connector_detail_keeps_other_suggestions_when_metadata_missing(self):
        """Suggestions other than the queried name itself are still offered."""
        with patch.object(connectors, "_fetch_option_rules", return_value=None):
            with patch.object(connectors, "_load_runtime_metadata", return_value={}):
                with patch.object(
                    connectors, "route_by_keyword", return_value=["Unknown", "Jdbc"]
                ):
                    detail = connectors.get_connector_detail("Unknown")

        self.assertIn("Did you mean: Jdbc?", detail)


class ValidateConnectorOptionsTest(unittest.TestCase):
    """A required option can still carry a defaultValue -- e.g.
    JdbcSinkOptions.SCHEMA_SAVE_MODE, which JdbcSinkFactory lists in
    `.required(...)` while the Option itself defaults to
    CREATE_SCHEMA_WHEN_NOT_EXIST. Omitting it is valid; the engine supplies
    the default. `validate_connector_options` used to flag it as missing
    regardless, and since it runs at the local (phase 1) gate, that false
    positive stopped the config from ever reaching the engine's own
    `--check`.
    """

    def test_validate_required_options_from_runtime_api(self):
        with patch.object(connectors, "_fetch_option_rules", return_value=_jdbc_api()):
            missing = connectors.validate_connector_options("Jdbc", set(), "sink")
            complete = connectors.validate_connector_options("Jdbc", {"url"}, "sink")

        self.assertEqual(missing["missing_required"], ["url"])
        self.assertFalse(missing["valid"])
        self.assertEqual(complete["missing_required"], [])
        self.assertTrue(complete["valid"])

    def test_a_required_option_with_a_default_is_not_reported_missing(self):
        metadata = {
            "required": [
                {"key": "url", "rule_type": "absolutely_required"},
                {
                    "key": "schema_save_mode",
                    "rule_type": "absolutely_required",
                    "default": "CREATE_SCHEMA_WHEN_NOT_EXIST",
                },
            ],
            "optional": [],
        }
        with patch(
            "seatunnel_cli.connectors.fetch_connector_metadata",
            return_value=metadata,
        ):
            result = connectors.validate_connector_options(
                "Jdbc", {"url"}, connector_type="sink"
            )

        self.assertEqual(result["missing_required"], [])
        self.assertTrue(result["valid"])

    def test_a_required_option_without_a_default_is_still_reported_missing(self):
        metadata = {
            "required": [{"key": "url", "rule_type": "absolutely_required"}],
            "optional": [],
        }
        with patch(
            "seatunnel_cli.connectors.fetch_connector_metadata",
            return_value=metadata,
        ):
            result = connectors.validate_connector_options(
                "Jdbc", set(), connector_type="sink"
            )

        self.assertEqual(result["missing_required"], ["url"])
        self.assertFalse(result["valid"])


if __name__ == "__main__":
    unittest.main()
