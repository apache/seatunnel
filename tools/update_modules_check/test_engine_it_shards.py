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

"""Regression tests for the engine IT matrix and its Failsafe filters."""

import unittest
from pathlib import Path
from tempfile import TemporaryDirectory

from engine_it_shards import (
    BASE,
    CONSOLE,
    SHARD_COUNT,
    discover_tests,
    split_tests,
    verify_reports,
    write_filter,
)


class EngineITShardsTest(unittest.TestCase):
    def test_filters_cover_each_class_once_including_upstream_modules(self):
        base = discover_tests(BASE)
        console = discover_tests(CONSOLE)
        self.assertTrue(base)
        self.assertTrue(console)
        upstream = {"org.apache.seatunnel.core.starter.spark.TestSparkStarterJarContentIT"}
        all_tests = base | console | upstream

        for count in {SHARD_COUNT, 2, 3}:
            with self.subTest(count=count), TemporaryDirectory() as tmp:
                shards = split_tests(base, count)
                seen = set()
                for part, assigned in enumerate(shards, 1):
                    output = Path(tmp) / "engine-it.txt"
                    option = write_filter(shards, part, output)
                    patterns = output.read_text(encoding="utf-8").splitlines()
                    if part == 1:
                        self.assertEqual(f"-Dfailsafe.excludesFile={output.resolve()}", option)
                        self.assertEqual("**/*$*", patterns.pop(0))
                    else:
                        self.assertEqual(f"-Dfailsafe.includesFile={output.resolve()}", option)
                    names = {path.removesuffix(".java").replace("/", ".") for path in patterns}
                    selected = all_tests - names if part == 1 else names
                    expected = assigned | console | upstream if part == 1 else assigned
                    self.assertEqual(expected, selected)
                    self.assertFalse(seen & selected)
                    seen.update(selected)
                self.assertEqual(all_tests, seen)

    def test_adding_a_test_preserves_existing_assignments(self):
        classes = discover_tests(BASE)
        before = split_tests(classes, SHARD_COUNT)
        after = split_tests(classes | {"org.example.NewIT"}, SHARD_COUNT)
        self.assertEqual(before, [shard & classes for shard in after])

    def test_reject_empty_shards_before_failsafe_can_run_the_full_suite(self):
        for count in (0, 2):
            with self.subTest(count=count), self.assertRaises(ValueError):
                split_tests({"org.example.OnlyIT"}, count)

    def test_discovery_and_report_verification(self):
        with TemporaryDirectory() as tmp:
            module = Path(tmp)
            sources = module / "src/test/java/org/example"
            sources.mkdir(parents=True)
            reports = module / "target/failsafe-reports"
            reports.mkdir(parents=True)
            for name in ("ITPrefix", "SuffixIT", "SuffixITCase", "UnitTest"):
                (sources / f"{name}.java").touch()
            expected = discover_tests(module)
            self.assertEqual(
                {"org.example.ITPrefix", "org.example.SuffixIT", "org.example.SuffixITCase"},
                expected,
            )
            with self.assertRaisesRegex(ValueError, "missing .*ITPrefix"):
                verify_reports(module, expected)
            for name in expected:
                (reports / f"TEST-{name}.xml").touch()
            verify_reports(module, expected)
            (reports / "TEST-org.example.OtherIT.xml").touch()
            with self.assertRaisesRegex(ValueError, "unexpected .*OtherIT"):
                verify_reports(module, expected)


if __name__ == "__main__":
    unittest.main()
