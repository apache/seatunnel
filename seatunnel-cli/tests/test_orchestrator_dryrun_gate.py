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

"""The engine's verdict on a config has to be able to change the outcome.

The engine `--check` ran only after the LLM validator had already passed the
config, and its result was appended to the explanation as a note while the
config was returned as a normal result. So the one gate that actually loads
the config could not stop it being delivered, and `_run_fix` was never given
an engine error to work from -- it only ever saw the validator's text.
"""

import json
import os
import shlex
import shutil
import stat
import tempfile
import unittest
from unittest import mock

from seatunnel_cli.agents import Orchestrator, _engine_rejection, dry_run_config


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


def _dryrun(phase2, valid=True, local="VALID"):
    return {
        "valid": valid,
        "phase1_local": local,
        "phase2_check": phase2,
        "phase3_api": None,
        "summary": "",
    }


class EngineRejectionTest(unittest.TestCase):
    """`phase2_check` has four shapes and only one of them is a rejection."""

    def test_an_explicit_failure_is_a_rejection(self):
        self.assertEqual(
            _engine_rejection(_dryrun("FAIL: ConfigRuntimeException: no such option")),
            "FAIL: ConfigRuntimeException: no such option",
        )

    def test_a_pass_is_not_a_rejection(self):
        self.assertIsNone(_engine_rejection(_dryrun("PASS")))

    def test_a_missing_engine_is_not_a_rejection(self):
        """`None` means nothing was checked, not that the config is bad.

        Gating on it would stop every host without the engine installed from
        ever receiving a config.
        """
        self.assertIsNone(_engine_rejection(_dryrun(None)))

    def test_a_check_that_could_not_run_is_not_a_rejection(self):
        """A subprocess timeout says nothing about the config.

        Treating anything that is not PASS as a rejection would send a good
        config into a rewrite because the engine was slow.
        """
        self.assertIsNone(_engine_rejection(_dryrun("TIMEOUT (30s)")))
        self.assertIsNone(_engine_rejection(_dryrun("ERROR: boom")))


class EngineRejectionReachesRepairTest(unittest.TestCase):
    def _run(self, dryruns, generated=None):
        """Drive the loop with a scripted sequence of dry-run outcomes."""
        orchestrator = Orchestrator(client=mock.MagicMock())
        skill = mock.MagicMock()
        skill.fill_and_check.return_value = []
        skill.fetch_all_metadata.return_value = "## Connector Option Rules\n"
        skill.build_enriched_prompt.return_value = "## User Request:\nx"

        configs = list(generated or [CONFIG_B])
        fix_calls: list[str] = []

        def run_fix(config, validation_errors, request=None, plan_text=""):
            fix_calls.append(validation_errors)
            if not configs:
                return {"config": None, "explanation": ""}
            return {"config": configs.pop(0), "explanation": ""}

        plan = mock.MagicMock(pipelines=[mock.MagicMock()], raw_plan_text="")

        with mock.patch.object(
            orchestrator, "_run_planner",
            return_value={"type": "plan", "content": "source: FakeSource\nsink: Console"},
        ), mock.patch("seatunnel_cli.skills.SkillExecutor", return_value=skill), \
             mock.patch("seatunnel_cli.skills.SkillRouter.match", return_value=[]), \
             mock.patch("seatunnel_cli.skills.parse_structured_plan", return_value=plan), \
             mock.patch("seatunnel_cli.agents._plan_conformance_errors", return_value=[]), \
             mock.patch.object(
                 orchestrator, "_run_config_generator",
                 return_value={"config": CONFIG_A, "explanation": ""}), \
             mock.patch.object(orchestrator, "_run_validator", return_value="PASS"), \
             mock.patch.object(orchestrator, "_run_fix", side_effect=run_fix), \
             mock.patch("seatunnel_cli.agents.dry_run_config",
                        side_effect=list(dryruns)):
            result = orchestrator.process_user_input("print the fake table")
        return result, fix_calls

    def test_a_rejected_config_is_repaired_instead_of_delivered(self):
        """Before this the validator's PASS delivered it with a footnote."""
        result, fix_calls = self._run(
            [_dryrun("FAIL: ConfigRuntimeException: option 'x' not recognised",
                     valid=False),
             _dryrun("PASS")]
        )

        self.assertEqual(len(fix_calls), 1, "the engine rejection should drive one repair")
        self.assertEqual(result["type"], "config")
        self.assertEqual(result["config"], CONFIG_B, "the repaired config is delivered")

    def test_the_repair_is_given_the_engine_error_itself(self):
        _result, fix_calls = self._run(
            [_dryrun("FAIL: ConfigRuntimeException: option 'x' not recognised",
                     valid=False),
             _dryrun("PASS")]
        )

        self.assertIn("the engine rejected this config", fix_calls[0])
        self.assertIn("option 'x' not recognised", fix_calls[0])

    def test_an_accepted_config_is_delivered_without_repair(self):
        result, fix_calls = self._run([_dryrun("PASS")])

        self.assertEqual(fix_calls, [])
        self.assertEqual(result["config"], CONFIG_A)
        self.assertIn("**Dry-run:** PASSED", result["explanation"])

    def test_a_host_without_the_engine_still_gets_its_config(self):
        result, fix_calls = self._run([_dryrun(None)])

        self.assertEqual(fix_calls, [], "a missing engine must not trigger repair")
        self.assertEqual(result["config"], CONFIG_A)

    def test_a_check_that_timed_out_does_not_trigger_repair(self):
        result, fix_calls = self._run([_dryrun("TIMEOUT (30s)", valid=False)])

        self.assertEqual(fix_calls, [])
        self.assertEqual(result["config"], CONFIG_A)
        self.assertIn("TIMEOUT (30s)", result["explanation"])

    def test_an_unresolved_rejection_is_reported_not_called_a_warning(self):
        """The repair budget running out is not a style note.

        Three rounds all rejected, and the repair keeps returning a config, so
        the loop exhausts its budget and takes the best-effort exit.
        """
        rejection = _dryrun("FAIL: ConfigRuntimeException: still wrong", valid=False)
        result, fix_calls = self._run(
            [rejection, rejection, rejection],
            generated=[CONFIG_B, CONFIG_A, CONFIG_B],
        )

        self.assertEqual(len(fix_calls), 3)
        self.assertEqual(result["type"], "config")
        self.assertIn("validation did not pass", result["content"])
        self.assertIn("still wrong", result["content"])
        self.assertIn("last_dry_run", result)
        # Carried in its own field because the code that renders a config
        # result does not display `content`; see the terminal test below.
        self.assertIn("still wrong", result["validation_failure"])

    def test_a_delivered_config_carries_no_validation_failure(self):
        result, _fix_calls = self._run([_dryrun("PASS")])

        self.assertNotIn("validation_failure", result)


class UnvalidatedConfigReachesTheTerminalTest(unittest.TestCase):
    """Routing the engine's rejection into repair is only half the problem.

    When the repair budget runs out the config is still handed back, and the
    code that renders a config result reads `config`, `explanation` and
    `dry_run` -- not `content`. So a config the engine rejected used to reach
    the user in a green panel, with the failure mentioned nowhere on screen.
    """

    def _render(self, result):
        from rich.console import Console

        from seatunnel_cli import cli as cli_module

        console = Console(theme=cli_module.THEME, width=200, record=True, no_color=True)
        cli = cli_module.SeaTunnelCLI(console)
        cli.orchestrator = mock.MagicMock()
        cli.orchestrator.process_user_input.return_value = result
        cli.orchestrator.conversation_history = []
        cli.session_manager = mock.MagicMock()
        cli._maybe_extract_memories = mock.MagicMock()
        cli._auto_save_config = mock.MagicMock(return_value=None)
        cli._stop_live = mock.MagicMock()

        cli._process_request("print the fake table")
        return console.export_text()

    def test_the_engine_rejection_is_shown_to_the_user(self):
        out = self._render(
            {
                "type": "config",
                "content": "Config generated, but validation did not pass",
                "config": CONFIG_A,
                "explanation": "",
                "validation_failure": (
                    "FAIL: the engine rejected this config during --check\n"
                    "FAIL: ConfigRuntimeException: option 'x' not recognised"
                ),
            }
        )

        self.assertIn("option 'x' not recognised", out)
        self.assertIn("did not pass validation", out)

    def test_a_validated_config_is_not_labelled_as_failing(self):
        out = self._render(
            {
                "type": "config",
                "content": "PASS",
                "config": CONFIG_A,
                "explanation": "",
                "dry_run": _dryrun("PASS"),
            }
        )

        self.assertIn("Generated SeaTunnel Config", out)
        self.assertNotIn("did not pass validation", out)
        self.assertNotIn("Unresolved validation failure", out)

    def test_a_bracketed_option_name_in_the_failure_is_not_dropped(self):
        # A lowercase tag-shaped substring like [endpoint] is data here, not
        # markup. Passed to Panel as a raw str, Console parses it as Rich
        # markup and silently removes it -- the option name the user most
        # needs to see would vanish from the very panel meant to show it.
        out = self._render(
            {
                "type": "config",
                "content": "Config generated, but validation did not pass",
                "config": CONFIG_A,
                "explanation": "",
                "validation_failure": "FAIL: option [endpoint] is required",
            }
        )

        self.assertIn("option [endpoint] is required", out)

    def test_an_unmatched_closing_tag_in_the_failure_does_not_crash(self):
        # A path like [/opt/seatunnel/conf] looks like an unmatched Rich
        # closing tag. Passed to Panel as a raw str this raises MarkupError,
        # so the panel built to show the failure would fail to render at all.
        out = self._render(
            {
                "type": "config",
                "content": "Config generated, but validation did not pass",
                "config": CONFIG_A,
                "explanation": "",
                "validation_failure": "FAIL: cannot read path [/opt/seatunnel/conf]",
            }
        )

        self.assertIn("cannot read path [/opt/seatunnel/conf]", out)


class LauncherFailureIsNotAnEngineVerdictTest(unittest.TestCase):
    """Only the engine may produce a `FAIL:`, because `FAIL:` triggers a rewrite.

    `seatunnel.sh` is `#!/bin/bash` and uses bash arrays (`args=("$@")`,
    `"${args[@]}"`). It was invoked as `["sh", sh_path, ...]`, so wherever
    /bin/sh is not bash -- dash on Debian and Ubuntu -- the shell aborted with
    `Syntax error: "(" unexpected` and exit code 2 before the engine read the
    config. Every non-zero exit was mapped to `FAIL: <stderr>`, so that shell
    error became an engine rejection and sent a perfectly valid config into the
    repair loop. These tests run a real script through the real subprocess call
    rather than a pre-built verdict, which is what the mocked fixtures above
    cannot catch.
    """

    def _launcher(self, body: str) -> str:
        directory = tempfile.mkdtemp(prefix="st_launcher_")
        self.addCleanup(shutil.rmtree, directory, True)
        path = os.path.join(directory, "seatunnel.sh")
        with open(path, "w", encoding="utf-8") as handle:
            handle.write(body)
        os.chmod(path, os.stat(path).st_mode | stat.S_IEXEC)
        return path

    def _run(self, launcher_path):
        with mock.patch("seatunnel_cli.agents._find_seatunnel_sh",
                        return_value=launcher_path), \
             mock.patch("seatunnel_cli.agents.validate_hocon", return_value="VALID"):
            return dry_run_config(CONFIG_A)

    def test_a_bash_array_launcher_is_not_reported_as_a_rejection(self):
        path = self._launcher(
            '#!/bin/bash\nargs=("$@")\n'
            '[[ " ${args[*]} " == *" --check --format json "* ]] || exit 1\n'
            'echo \'{"schemaVersion":"1.0","valid":true,"phase":"static","errors":[]}\'\n'
        )

        result = self._run(path)

        self.assertEqual(result["phase2_check"], "PASS")
        self.assertIsNone(_engine_rejection(result))

    def test_a_shell_syntax_error_is_reported_as_could_not_run(self):
        path = self._launcher("#!/bin/bash\nthis is ( not valid shell\n")

        result = self._run(path)

        self.assertTrue(
            result["phase2_check"].startswith("ERROR:"),
            result["phase2_check"],
        )
        # The decisive part: a broken install must not consume repair budget.
        self.assertIsNone(_engine_rejection(result))

    def test_a_launcher_that_cannot_be_found_is_not_a_rejection(self):
        result = self._run("/nonexistent/path/to/seatunnel.sh")

        self.assertIsNone(_engine_rejection(result))

    def test_a_real_engine_rejection_is_still_a_rejection(self):
        # Only the structured error should reach the repair loop, not JVM logs.
        path = self._launcher(
            '#!/bin/bash\n'
            'echo "unrelated warning" >&2\n'
            'echo \'{"schemaVersion":"1.0","valid":false,"phase":"static",'
            '"errors":[{"location":"source[0](Jdbc)","plugin":"Jdbc","optionPath":"url",'
            '"ruleCategory":"option","message":"option [url] is required"}]}\'\n'
            'exit 1\n'
        )

        result = self._run(path)

        self.assertTrue(result["phase2_check"].startswith("FAIL:"))
        self.assertIsNotNone(_engine_rejection(result))
        self.assertIn("option [url] is required", _engine_rejection(result))
        self.assertNotIn("unrelated warning", result["summary"])

    def test_launcher_failure_is_incomplete_even_with_exit_one(self):
        for diagnostic in (
            "SeaTunnel requires Java 11 or newer, but Java 8 was detected",
            "Could not create the Java Virtual Machine",
            "Unknown option: --format",
        ):
            with self.subTest(diagnostic=diagnostic):
                path = self._launcher(f"echo {shlex.quote(diagnostic)} >&2\nexit 1\n")
                result = self._run(path)
                self.assertFalse(result["valid"])
                self.assertIn("INCOMPLETE", result["summary"])
                self.assertIn(diagnostic, result["summary"])
                self.assertIsNone(_engine_rejection(result))

    def test_launcher_diagnostic_is_preserved_without_credentials(self):
        diagnostic = "Unknown option: --format, token=example-secret"
        header = {"schemaVersion": "1.0", "phase": "static"}
        for output in (
            {"error": diagnostic},
            dict(header, error=diagnostic),
            dict(header, error={}, message=diagnostic),
        ):
            with self.subTest(output=output):
                path = self._launcher(f"echo {shlex.quote(json.dumps(output))}\nexit 1\n")
                result = self._run(path)
                self.assertIn("INCOMPLETE", result["summary"])
                self.assertIn("Unknown option: --format", result["summary"])
                self.assertNotIn("example-secret", result["summary"])
                self.assertIsNone(_engine_rejection(result))

    def test_jvm_notice_does_not_hide_a_launcher_error_on_stdout(self):
        notice = "Picked up JAVA_TOOL_OPTIONS: -Ddb.password=private-value"
        error = "Initial heap size exceeds maximum, token=private-token"
        for stdout in (error, json.dumps({"error": error, "config": "private-config"})):
            with self.subTest(stdout=stdout):
                path = self._launcher(
                    f"echo {shlex.quote(notice)} >&2\necho {shlex.quote(stdout)}\nexit 1\n"
                )
                result = self._run(path)
                self.assertIn("INCOMPLETE", result["summary"])
                self.assertIn("Picked up JAVA_TOOL_OPTIONS", result["phase2_check"])
                self.assertIn("Initial heap size", result["phase2_check"])
                self.assertNotIn("private-", result["summary"])
                self.assertIsNone(_engine_rejection(result))

    def test_long_launcher_diagnostics_keep_both_tails_within_the_limit(self):
        padding = "x" * 600
        path = self._launcher(f"echo '{padding} stderr' >&2\necho '{padding} stdout'\nexit 1\n")
        result = self._run(path)
        detail = result["phase2_check"].split("(exit 1): ", 1)[1]
        self.assertLessEqual(len(detail), 500)
        self.assertIn("stderr", detail)
        self.assertIn("stdout", detail)
        self.assertIsNone(_engine_rejection(result))

    def test_incomplete_json_is_not_echoed_with_the_launcher_diagnostic(self):
        path = self._launcher(
            'echo "launcher stopped" >&2\necho \'{"token":"private-value",\'\nexit 1\n'
        )
        result = self._run(path)
        self.assertIn("launcher stopped", result["summary"])
        self.assertNotIn("private-value", result["summary"])
        self.assertIsNone(_engine_rejection(result))

    def test_nullable_error_fields_are_required_even_when_unavailable(self):
        error = {
            "location": None, "plugin": None, "optionPath": None,
            "ruleCategory": None, "message": "missing option",
        }
        failure = {"schemaVersion": "1.0", "phase": "static", "valid": False, "errors": [error]}
        path = self._launcher(f"echo {shlex.quote(json.dumps(failure))}\nexit 1\n")
        self.assertEqual(_engine_rejection(self._run(path)), "FAIL: missing option")

        for field in ("location", "plugin", "optionPath", "ruleCategory"):
            missing = error.copy()
            del missing[field]
            for malformed in (missing, {**error, field: []}):
                with self.subTest(field=field, error=malformed):
                    output = json.dumps(dict(failure, errors=[error, malformed]))
                    result = self._run(self._launcher(f"echo {shlex.quote(output)}\nexit 1\n"))
                    self.assertIn("INCOMPLETE", result["summary"])
                    self.assertIsNone(_engine_rejection(result))

    def test_untrusted_output_is_neither_a_pass_nor_a_rejection(self):
        error = {
            "location": "source[0](Jdbc)", "plugin": "Jdbc", "optionPath": "url",
            "ruleCategory": "option", "message": "missing option",
        }
        failure = {
            "schemaVersion": "1.0", "phase": "static", "valid": False,
            "errors": [error],
        }
        for code, output in (
            (0, ""), (0, "VALID"), (1, "invalid config"), (1, "{"), (1, "[]"),
            (1, json.dumps(dict(failure, schemaVersion="2.0"))),
            (1, json.dumps(dict(failure, phase="connectivity"))),
            (1, json.dumps(dict(failure, valid=0))),
            (1, json.dumps(dict(failure, errors=[]))),
            (1, json.dumps(dict(failure, errors=[dict(error, message=" ")]))),
            (1, json.dumps(dict(failure, errors=[dict(error, message="Validation failed")]))),
            (1, json.dumps(dict(failure, errors=[dict(error, ruleCategory=[])]))),
            (1, json.dumps(dict(failure, errors=[error, None]))),
            (1, json.dumps(dict(failure, valid=True, errors=[]))),
            (0, json.dumps(failure)),
            (2, json.dumps(failure)),
        ):
            with self.subTest(code=code, output=output):
                path = self._launcher(f"echo {shlex.quote(output)}\nexit {code}\n")
                result = self._run(path)
                self.assertFalse(result["valid"])
                self.assertIn("INCOMPLETE", result["summary"])
                self.assertIsNone(_engine_rejection(result))


class CheckCommandHonoursTheVerdictTaxonomyTest(unittest.TestCase):
    """`/check` consumes the same verdict and had none of the same handling.

    It labelled every non-PASS phase-2 result as `FAIL` in red, so a TIMEOUT or
    an ERROR -- neither of which is a verdict -- was shown as an engine
    rejection. It rendered the engine's stderr as a bare string, the same
    markup hazard already fixed on the config-result path, and command
    dispatch has no try/except so an unmatched bracket would take down the
    REPL. And once this PR added ERROR early-returns with an empty `summary`,
    it printed an empty panel and then spent an LLM diagnose round on that
    empty string -- breaking, in this sibling path, the invariant the
    generation path now keeps.
    """

    def _check(self, dryrun):
        from rich.console import Console

        from seatunnel_cli import cli as cli_module

        console = Console(theme=cli_module.THEME, width=200, record=True, no_color=True)
        cli = cli_module.SeaTunnelCLI(console)
        cli.last_config = CONFIG_A
        diagnosed: list[str] = []
        cli._show_error_and_diagnose = lambda text: diagnosed.append(text)

        with mock.patch("seatunnel_cli.agents.dry_run_config", return_value=dryrun):
            cli._check_config()
        return console.export_text(), diagnosed

    def test_a_check_that_could_not_run_is_not_labelled_fail(self):
        out, diagnosed = self._check({
            "valid": False,
            "phase1_local": "VALID",
            "phase2_check": "ERROR: could not run /opt/seatunnel/bin/seatunnel.sh",
            "phase3_api": None,
            "summary": "Dry-run INCOMPLETE (engine --check did not run)",
        })

        self.assertIn("ERROR", out)
        self.assertIn("no verdict", out)
        self.assertNotIn("FAIL", out)
        # The decisive part: no repair round on a config nothing evaluated.
        self.assertEqual(diagnosed, [])

    def test_a_timeout_is_not_labelled_fail_either(self):
        out, diagnosed = self._check({
            "valid": False,
            "phase1_local": "VALID",
            "phase2_check": "TIMEOUT (30s)",
            "phase3_api": None,
            "summary": "Dry-run COMPLETED (partial)",
        })

        self.assertIn("TIMEOUT", out)
        self.assertNotIn("FAIL", out)
        self.assertEqual(diagnosed, [])

    def test_a_real_engine_rejection_is_still_diagnosed(self):
        _out, diagnosed = self._check({
            "valid": False,
            "phase1_local": "VALID",
            "phase2_check": "FAIL: ConfigRuntimeException: bad option",
            "phase3_api": None,
            "summary": "Dry-run FAILED (engine --check)\nEngine: bad option",
        })

        self.assertEqual(len(diagnosed), 1)
        self.assertIn("bad option", diagnosed[0])

    def test_a_local_validation_failure_is_still_diagnosed(self):
        # phase2 is None here, so a naive "did the engine check run" test would
        # wrongly skip this -- local validation found real, repairable errors.
        _out, diagnosed = self._check({
            "valid": False,
            "phase1_local": "INVALID\nERROR: sink section is missing",
            "phase2_check": None,
            "summary": "Dry-run FAILED (local validation)\nERROR: sink section is missing",
        })

        self.assertEqual(len(diagnosed), 1)
        self.assertIn("sink section is missing", diagnosed[0])

    def test_a_bracketed_engine_diagnostic_does_not_crash_the_repl(self):
        out, _diagnosed = self._check({
            "valid": False,
            "phase1_local": "VALID",
            "phase2_check": "FAIL: cannot read [/opt/seatunnel/conf], option [endpoint] required",
            "phase3_api": None,
            "summary": "Dry-run FAILED (engine --check)\ncannot read [/opt/seatunnel/conf]",
        })

        self.assertIn("[/opt/seatunnel/conf]", out)
        self.assertIn("[endpoint]", out)


if __name__ == "__main__":
    unittest.main()
