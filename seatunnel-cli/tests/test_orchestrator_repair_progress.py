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

"""A repair round that changes nothing must end the loop.

The validation loop ran a fixed three rounds: validate, repair, validate
again. Nothing checked whether a repair actually changed the config, so a
repair that handed back what it was given started another round with
identical input to the same validator and the same repair agent -- an
outcome it had already produced. On a fixed 100-task benchmark this showed
up as 283 internal fix rounds with 95 of 100 tasks triggering at least one,
including trivial FakeSource-to-Console tasks hitting the maximum of three.

Reported in #13417, which lists this as one of three separate problems in
this loop. This covers only the missing stop condition.
"""

import unittest
from unittest import mock

from seatunnel_cli.agents import Orchestrator, _normalised_config
from seatunnel_cli.skills import PipelineSlot, StructuredPlan


PLAN = StructuredPlan(
    pipelines=[PipelineSlot("pipeline_1", "FakeSource", "Console", mode="BATCH")],
    raw_plan_text="source: FakeSource\nsink: Console\nmode: BATCH",
)

CONFIG_A = """env {
  job.mode = "BATCH"
}
source {
  FakeSource {}
}
sink {
  Console {}
}
"""

CONFIG_B = CONFIG_A.replace('job.mode = "BATCH"', 'job.mode = "BATCH"\n  parallelism = 1')

FIXED_CATALOG = {
    "sources": ["FakeSource", "Jdbc"],
    "sinks": ["Console", "Jdbc"],
    "transforms": ["Sql"],
}


class NormalisedConfigTest(unittest.TestCase):
    """Only whitespace may be normalised away."""

    def test_trailing_whitespace_and_blank_lines_do_not_count_as_a_change(self):
        self.assertEqual(
            _normalised_config("a = 1\n\nb = 2   \n"),
            _normalised_config("a = 1\nb = 2\n"),
        )

    def test_crlf_does_not_count_as_a_change(self):
        self.assertEqual(
            _normalised_config("a = 1\r\nb = 2\r\n"),
            _normalised_config("a = 1\nb = 2\n"),
        )

    def test_a_real_edit_is_still_a_change(self):
        self.assertNotEqual(_normalised_config(CONFIG_A), _normalised_config(CONFIG_B))

    def test_a_comment_is_not_stripped(self):
        # Deciding whether a `#` is a comment or part of a quoted value is not
        # worth the risk of calling two different configs equal.
        self.assertNotEqual(
            _normalised_config("a = 1\n"),
            _normalised_config("a = 1\n# note\n"),
        )


class RepairLoopStopsWithoutProgressTest(unittest.TestCase):
    def setUp(self):
        patcher = mock.patch(
            "seatunnel_cli.connectors.list_connector_names",
            return_value=FIXED_CATALOG,
        )
        patcher.start()
        self.addCleanup(patcher.stop)

    def _run(self, first_config, repaired_configs):
        """Drive the loop with a validator that never passes.

        A permanently failing validator is what exposes the missing stop
        condition: the loop only ever leaves early on a PASS, so without one
        it spends its whole budget.
        """
        orchestrator = Orchestrator(client=mock.MagicMock())
        skill = mock.MagicMock()
        skill.fill_and_check.return_value = []
        skill.fetch_all_metadata.return_value = "## Connector Option Rules\n"
        skill.build_enriched_prompt.return_value = "## User Request:\nx"

        fix_calls: list[str] = []

        def run_fix(config, validation_errors, request=None, plan_text=""):
            fix_calls.append(config)
            if not repaired_configs:
                return {"config": None, "explanation": ""}
            return {"config": repaired_configs.pop(0), "explanation": ""}

        with mock.patch.object(
            orchestrator, "_run_planner",
            return_value={"type": "plan", "content": PLAN.raw_plan_text},
        ), mock.patch("seatunnel_cli.skills.SkillExecutor", return_value=skill), \
             mock.patch("seatunnel_cli.skills.SkillRouter.match", return_value=[]), \
             mock.patch("seatunnel_cli.skills.parse_structured_plan",
                        return_value=PLAN), \
             mock.patch.object(
                 orchestrator, "_run_config_generator",
                 return_value={"config": first_config, "explanation": ""}), \
             mock.patch.object(orchestrator, "_run_validator",
                               return_value="FAIL: something the model disliked"), \
             mock.patch.object(orchestrator, "_run_fix", side_effect=run_fix), \
             mock.patch("seatunnel_cli.agents.dry_run_config",
                        return_value={"valid": True, "phase1_local": "VALID",
                                      "phase2_check": "PASS", "phase3_api": None,
                                      "summary": ""}):
            result = orchestrator.process_user_input("print the fake table")
        return result, fix_calls

    def test_a_repair_that_returns_the_same_config_ends_the_loop(self):
        result, fix_calls = self._run(CONFIG_A, [CONFIG_A, CONFIG_A, CONFIG_A])

        self.assertEqual(
            len(fix_calls), 1,
            "a repair that changed nothing must not be followed by another round",
        )
        self.assertEqual(result["type"], "config")
        self.assertEqual(result["config"], CONFIG_A)

    def test_whitespace_only_rewrite_also_ends_the_loop(self):
        cosmetic = CONFIG_A.replace("\n", "   \n") + "\n\n"
        result, fix_calls = self._run(CONFIG_A, [cosmetic, CONFIG_A, CONFIG_A])

        self.assertEqual(len(fix_calls), 1)
        # The returned config is the repair's own output, as before -- only the
        # decision to stop is new.
        self.assertEqual(result["config"], cosmetic)

    def test_a_repair_that_changes_the_config_still_gets_its_rounds(self):
        # Alternating A -> B -> A keeps every round making a real change, so
        # the budget must still be spent in full.
        _result, fix_calls = self._run(CONFIG_A, [CONFIG_B, CONFIG_A, CONFIG_B])

        self.assertEqual(len(fix_calls), 3, "real progress must not be cut short")

    def test_a_repair_that_returns_nothing_still_ends_the_loop(self):
        _result, fix_calls = self._run(CONFIG_A, [])

        self.assertEqual(len(fix_calls), 1)


if __name__ == "__main__":
    unittest.main()
