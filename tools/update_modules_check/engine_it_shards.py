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

"""Partition the Zeta engine Failsafe tests without changing local Maven builds."""

import argparse
import json
import zlib
from pathlib import Path


ENGINE = Path(__file__).resolve().parents[2] / "seatunnel-e2e/seatunnel-engine-e2e"
BASE = ENGINE / "connector-seatunnel-e2e-base"
CONSOLE = ENGINE / "connector-console-seatunnel-e2e"

SHARD_COUNT = 2
# Tuned against Failsafe class times from dev builds 4044, 4050 and 4051 and
# nightlies 5211 and 5212. Keep the seed stable as new test classes arrive.
SHARD_SEED = 12530


def discover_tests(module):
    """Match Failsafe's default IT*, *IT and *ITCase classes by package path."""
    root = module / "src/test/java"
    return {
        ".".join(path.relative_to(root).with_suffix("").parts)
        for path in root.rglob("*.java")
        if path.stem.startswith("IT") or path.stem.endswith(("IT", "ITCase"))
    }


def split_tests(classes, count):
    if count < 1:
        raise ValueError("Engine IT shard count must be positive")
    shards = [set() for _ in range(count)]
    for name in classes:
        key = f"{SHARD_SEED}:{name}".encode("utf-8")
        shards[zlib.crc32(key) % count].add(name)
    # Failsafe falls back to its default includes if the filter file is empty.
    if not all(shards):
        raise ValueError("Empty engine IT shard, check the test sources and shard count")
    return shards


def write_filter(shards, part, output):
    # Part 1 owns Console and the upstream ITs brought in by -am. Exclude only
    # the Base classes assigned elsewhere, retaining Failsafe's inner-class
    # exclusion. Other parts opt in to their own Base classes exclusively.
    if part == 1:
        option = "excludesFile"
        classes = set().union(*shards[1:])
        patterns = ["**/*$*"]
    else:
        option = "includesFile"
        classes = shards[part - 1]
        patterns = []
    patterns.extend(name.replace(".", "/") + ".java" for name in sorted(classes))
    output.write_text("\n".join(patterns) + "\n", encoding="utf-8")
    return f"-Dfailsafe.{option}={output.resolve()}"


def verify_reports(module, expected):
    reports = module / "target/failsafe-reports"
    actual = {path.name[5:-4] for path in reports.glob("TEST-*.xml")}
    if actual != expected:
        raise ValueError(
            f"{module.name} Failsafe report mismatch: missing {sorted(expected - actual)}, "
            f"unexpected {sorted(actual - expected)}"
        )
    print(f"{module.name}: verified {len(actual)} IT class reports")


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    mode = parser.add_mutually_exclusive_group(required=True)
    mode.add_argument("--matrix", action="store_true")
    mode.add_argument("--output", type=Path)
    mode.add_argument("--verify", action="store_true")
    parser.add_argument("--shard", type=int, choices=range(1, SHARD_COUNT + 1))
    args = parser.parse_args()
    shards = split_tests(discover_tests(BASE), SHARD_COUNT)
    if args.matrix:
        print(json.dumps(list(range(1, SHARD_COUNT + 1))))
    elif args.shard is None:
        parser.error("--shard is required with --output or --verify")
    elif args.verify:
        verify_reports(BASE, shards[args.shard - 1])
        verify_reports(CONSOLE, discover_tests(CONSOLE) if args.shard == 1 else set())
    else:
        print(write_filter(shards, args.shard, args.output))


if __name__ == "__main__":
    main()
