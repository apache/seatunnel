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

# !/usr/bin/python
"""
Comprehensive connector registration completeness check.

Verifies that every new connector module is registered in ALL required configuration
files. A connector that misses even one of these registrations will be silently broken:
not distributed, not discoverable by name, and not installable via install-plugin.sh.

Registration points checked (all are ERRORS):
  1. seatunnel-connectors-v2/pom.xml              -- Maven module (required for compile/build)
  2. seatunnel-dist/pom.xml  <scope>provided>     -- Dist packaging (connectors/ directory)
  3. plugin-mapping.properties                    -- Runtime connector-name -> jar resolution
  4. config/plugin_config                         -- download list for connectors not in the release

Modes of operation:
  --base-ref <ref>   CI diff mode: check only connectors newly added against <ref>.
                     Use this in CI via GITHUB_BASE_REF. Avoids false positives from
                     pre-existing historical omissions in the repository.
  (no arg)           Static mode: check all connector modules. Some checks may report
                     pre-existing omissions that are known and intentional.
  --maven-projects   Print the reactor selection for the compiled architecture checks.

Usage:
    python tools/architecture/check_connector_registration.py
    python tools/architecture/check_connector_registration.py --base-ref origin/dev
    python tools/architecture/check_connector_registration.py --base-ref upstream/dev

Exit codes:
    0 - All checked connectors pass all critical registration checks
    1 - One or more critical registrations are missing
"""

import argparse
import os
import re
import subprocess
import sys
import xml.etree.ElementTree as ET
from fnmatch import fnmatchcase
from pathlib import Path

# ---------------------------------------------------------------------------
# Exclusion sets: modules that are intentionally NOT standalone connectors
# and therefore do NOT need all registration entries.
# ---------------------------------------------------------------------------

# Base/utility modules that are never deployed as standalone connectors.
# These lack factory implementations and are dependencies of real connectors.
EXCLUDED_FROM_ALL = {
    "connector-common",
    "connector-file-base",
    "connector-file-base-hadoop",
    "connector-cdc-base",
    "connector-cdc-pg-base",
}

# ---------------------------------------------------------------------------
# Parsing helpers
# ---------------------------------------------------------------------------


POM_NAMESPACE = "http://maven.apache.org/POM/4.0.0"
SEATUNNEL_GROUP = "org.apache.seatunnel"
CONNECTOR_ARTIFACT = r"connector-[A-Za-z0-9_.-]+"
MAPPING_LINE = re.compile(
    rf"(seatunnel\.(?:source|sink)\.[^=:\s]+)\s*=\s*({CONNECTOR_ARTIFACT})"
)


def read_pom(pom_path):
    """Use the same element paths for POMs with or without the Maven namespace."""
    project = ET.parse(pom_path).getroot()
    prefix = "{" + POM_NAMESPACE + "}"
    for element in project.iter():
        if element.tag.startswith(prefix):
            element.tag = element.tag[len(prefix):]
    return project


def get_artifact_id(pom_path):
    """Read the project coordinate, not the parent or a dependency coordinate."""
    return read_pom(pom_path).findtext("artifactId", "").strip()


def connector_projects(connectors_dir):
    """Find Maven projects even if their parent's module declaration is missing."""
    for root, dirs, files in os.walk(connectors_dir):
        dirs[:] = [directory for directory in dirs if directory not in ("src", "target")]
        if "pom.xml" in files:
            yield Path(root)


def find_all_connector_modules(connectors_dir):
    """
    Walk seatunnel-connectors-v2/ and return a dict of {artifactId -> abs_dir_path}
    for every connector module that has both a pom.xml and a src/ directory.
    Excludes modules in EXCLUDED_FROM_ALL.
    """
    modules = {}
    for project in connector_projects(connectors_dir):
        if not (project / "src").is_dir():
            continue
        artifact_id = get_artifact_id(project / "pom.xml")
        if (
            artifact_id
            and artifact_id.startswith("connector-")
            and artifact_id not in EXCLUDED_FROM_ALL
        ):
            modules[artifact_id] = str(project)
    return modules


def get_new_connector_modules_from_diff(repo_root, base_ref, connectors_dir):
    """
    Return {artifactId -> abs_dir_path} for connector modules whose pom.xml was
    ADDED (not modified) in the diff between base_ref and HEAD.
    Only top-level connector directories (depth=1 under seatunnel-connectors-v2/)
    are considered as "new" connectors; subdirectory additions within an existing
    connector are not treated as new standalone connectors.
    """
    try:
        result = subprocess.run(
            ["git", "diff", "--name-only", "--diff-filter=A", f"{base_ref}...HEAD"],
            capture_output=True,
            text=True,
            cwd=repo_root,
            check=True,
        )
    except subprocess.CalledProcessError as e:
        print(
            f"WARNING: git diff failed (base_ref={base_ref}): {e}. "
            "Falling back to static full scan."
        )
        return None

    new_modules = {}
    # Match exactly: seatunnel-connectors-v2/connector-<name>/pom.xml (no deeper path)
    pattern = re.compile(
        r"seatunnel-connectors-v2/(connector-[^/]+)/pom\.xml$"
    )
    for line in result.stdout.strip().splitlines():
        m = pattern.match(line)
        if not m:
            continue
        connector_dir = m.group(1)
        abs_pom = os.path.join(repo_root, "seatunnel-connectors-v2", connector_dir, "pom.xml")
        if not os.path.isfile(abs_pom):
            continue
        artifact_id = get_artifact_id(abs_pom)
        if (
            artifact_id
            and artifact_id.startswith("connector-")
            and artifact_id not in EXCLUDED_FROM_ALL
        ):
            new_modules[artifact_id] = os.path.join(
                repo_root, "seatunnel-connectors-v2", connector_dir
            )
    return new_modules


# ---------------------------------------------------------------------------
# Per-registration-point checkers
# ---------------------------------------------------------------------------


def is_module_declared_in_parent_pom(connector_abs_dir):
    """
    Return True if the connector's parent directory has a pom.xml that declares
    this connector as a <module>.  This handles both top-level connectors
    (parent = seatunnel-connectors-v2/) and nested sub-connectors
    (parent = seatunnel-connectors-v2/connector-cdc/, etc.).
    """
    parent_dir = os.path.dirname(connector_abs_dir)
    parent_pom = os.path.join(parent_dir, "pom.xml")
    if not os.path.isfile(parent_pom):
        return False
    connector_dir_name = os.path.basename(connector_abs_dir)
    project = read_pom(parent_pom)
    # Modules can also be registered in a Maven profile.
    return any(
        (module.text or "").strip() == connector_dir_name
        for path in ("modules/module", "profiles/profile/modules/module")
        for module in project.findall(path)
    )


def build_dist_registered(dist_pom_path, *, profiles=("seatunnel", "release")):
    """Return the unclassified, provided connector JARs declared for distribution.

    Apply each requested profile over the root dependencies independently:

        root POM + seatunnel profile --> CI candidates
        root POM + release profile   --> release candidates

    The result is the union of the requested profiles. A declaration makes a JAR
    eligible for assembly, but does not guarantee that it will be shipped.
    """
    project = read_pom(dist_pom_path)
    sections = [("project", project)] + [
        (name, project.find(f"profiles/profile[id='{name}']")) for name in profiles
    ]
    declarations = {}
    for section_name, section in sections:
        scopes = declarations[section_name] = {}
        if section is None:
            continue
        for dependency in section.findall("dependencies/dependency"):
            identifier = dependency.findtext("artifactId", "").strip()
            group = dependency.findtext("groupId", "").strip()
            if group not in (SEATUNNEL_GROUP, "${project.groupId}") or not re.fullmatch(
                CONNECTOR_ARTIFACT, identifier
            ):
                continue

            artifact_type = dependency.findtext("type", "").strip() or "jar"
            classifier = dependency.findtext("classifier", "").strip()
            coordinate = (identifier, artifact_type, classifier)
            if coordinate in scopes:
                dependency_id = ":".join(part for part in (SEATUNNEL_GROUP, *coordinate) if part)
                raise ValueError(
                    f"{dist_pom_path} ({section_name}): duplicate connector dependency {dependency_id}"
                )
            scopes[coordinate] = dependency.findtext("scope", "").strip()

    # The release and CI profiles are alternatives. Each overrides the root dependencies.
    return {
        identifier
        for name in profiles
        for (identifier, artifact_type, classifier), scope in {
            **declarations["project"], **declarations[name]
        }.items()
        if scope == "provided" and artifact_type == "jar" and not classifier
    }


def assembly_connector_jars(assembly, candidates):
    """Return the candidates shipped as JARs under connectors/ by this assembly.

    Only dependency sets that accept provided JARs without unpacking qualify.
    Includes and excludes decide which of the supplied artifact IDs actually
    land there. This check does not resolve any additional dependencies.
    """
    namespace = {"": assembly.tag[1:].split("}", 1)[0]} if assembly.tag.startswith("{") else {}
    connector_sets = [
        item for item in assembly.findall("dependencySets/dependencySet", namespace)
        if item.findtext("outputDirectory", "", namespace).strip().strip("/") == "connectors"
        and item.findtext("scope", "runtime", namespace).strip() == "provided"
        and item.findtext("unpack", "false", namespace).strip() == "false"
    ]

    def selects_jar(dependency_set, identifier):
        group_artifact = f"{SEATUNNEL_GROUP}:{identifier}"
        coordinates = (group_artifact, f"{group_artifact}:jar")

        def matches(path):
            return any(
                fnmatchcase(coordinate, pattern.text.strip())
                for pattern in dependency_set.findall(path, namespace)
                for coordinate in coordinates
            )

        includes = dependency_set.findall("includes/include", namespace)
        return (not includes or matches("includes/include")) and not matches("excludes/exclude")

    return {
        identifier for identifier in candidates
        if any(selects_jar(item, identifier) for item in connector_sets)
    }


def release_bundled_connectors(dist_pom_path):
    """Identify connectors preinstalled in the release without building an archive.

        Release POM                  Release binary assembly
      (provided connector JARs)     (JAR placement under connectors/)
                  |                                |
                  +------------ both -------------+
                                 |
                                 v
                          Preinstalled JARs

    Only the binary descriptor selected by the release profile counts. A
    connector that ships only in the CI binary still needs a plugin_config entry.
    """
    descriptor = read_pom(dist_pom_path).findtext(
        "profiles/profile[id='release']/build/plugins/plugin[artifactId='maven-assembly-plugin']"
        "/executions/execution[id='bin']/configuration/descriptors/descriptor",
        "",
    ).strip()
    if not descriptor:
        return set()
    assembly = ET.parse(Path(dist_pom_path).parent / descriptor).getroot()
    release_jars = build_dist_registered(dist_pom_path, profiles=("release",))
    return assembly_connector_jars(assembly, release_jars)


def build_plugin_mapping_jars(plugin_mapping_path):
    """Read the active source/sink entries and reject ambiguous discovery names."""
    mappings = {}
    with open(plugin_mapping_path, "r", encoding="utf-8") as f:
        for number, line in enumerate(f, 1):
            entry = line.strip()
            if not entry or entry.startswith(("#", "!")):
                continue
            match = MAPPING_LINE.fullmatch(entry)
            if not match:
                raise ValueError(f"{plugin_mapping_path}:{number}: invalid source/sink mapping")
            name, artifact = match.groups()
            # Discovery compares plugin names without regard to case.
            key = name.lower()
            if key in mappings:
                raise ValueError(f"{plugin_mapping_path}:{number}: duplicate plugin mapping {name}")
            mappings[key] = artifact
    return set(mappings.values())


def build_plugin_config_set(plugin_config_path):
    """Read installable artifact IDs as install-plugin.sh reads them, without trimming."""
    names = set()
    with open(plugin_config_path, "r", encoding="utf-8", newline="") as f:
        for number, line in enumerate(f, 1):
            artifact = line.rstrip("\n")
            if not artifact or artifact.startswith(("#", "-")):
                continue
            if not re.fullmatch(CONNECTOR_ARTIFACT, artifact):
                raise ValueError(f"{plugin_config_path}:{number}: invalid connector artifact ID")
            names.add(artifact)
    return names


# ---------------------------------------------------------------------------
# Main
# ---------------------------------------------------------------------------


def parse_args():
    parser = argparse.ArgumentParser(
        description="Check connector registration completeness."
    )
    parser.add_argument(
        "--base-ref",
        metavar="REF",
        default=os.environ.get("GITHUB_BASE_REF", ""),
        help=(
            "Git ref to diff against (e.g. 'origin/dev'). "
            "When set, only newly added connectors are checked. "
            "Defaults to GITHUB_BASE_REF env var."
        ),
    )
    parser.add_argument(
        "--maven-projects",
        action="store_true",
        help="Print Maven -pl paths for all connector projects with production Java sources.",
    )
    return parser.parse_args()


def main():
    """Validate the selected connectors, or print the reactor selection for CI.

    The availability check accepts either a preinstalled release JAR or an
    installer entry. The Maven module, dist declaration and runtime name
    mapping are required regardless of which route makes the JAR available.
    """
    args = parse_args()
    repo_root = Path(__file__).resolve().parents[2]
    connectors_dir = os.path.join(repo_root, "seatunnel-connectors-v2")
    dist_pom = os.path.join(repo_root, "seatunnel-dist", "pom.xml")
    plugin_mapping = os.path.join(repo_root, "plugin-mapping.properties")
    plugin_config = os.path.join(repo_root, "config", "plugin_config")

    if args.maven_projects:
        modules = sorted(
            project.relative_to(repo_root).as_posix()
            for project in connector_projects(connectors_dir)
            if (project / "src/main/java").is_dir()
        )
        if not modules:
            sys.exit("ERROR: No connector projects with production Java sources found")
        print(",".join(modules))
        return

    # --- Validate required files exist ---
    for path in [
        connectors_dir,
        dist_pom,
        plugin_mapping,
        plugin_config,
    ]:
        if not os.path.exists(path):
            print(f"ERROR: Required file not found: {path}")
            sys.exit(1)

    # --- Determine which connectors to check ---
    base_ref = args.base_ref.strip()
    diff_mode = False

    if base_ref:
        # CI diff mode: only check connectors newly added in this PR
        # Prefix with 'origin/' if it looks like a plain branch name and not already prefixed
        if "/" not in base_ref:
            base_ref = "origin/" + base_ref
        print(f"CI diff mode: checking connectors newly added against {base_ref}")
        connectors_to_check = get_new_connector_modules_from_diff(
            repo_root, base_ref, connectors_dir
        )
        if connectors_to_check is None:
            # git diff failed; fall back to static mode
            connectors_to_check = find_all_connector_modules(connectors_dir)
        elif not connectors_to_check:
            print("No new connector modules detected in this diff. Nothing to check.")
            sys.exit(0)
        else:
            diff_mode = True
            print(
                f"Found {len(connectors_to_check)} new connector(s): "
                + ", ".join(sorted(connectors_to_check))
            )
    else:
        # Static mode: check all connectors with source code
        print("Static mode: checking all connector modules with source code.")
        connectors_to_check = find_all_connector_modules(connectors_dir)

    print(f"Total connectors to check: {len(connectors_to_check)}")
    print()

    # --- Load registration data from all files ---
    try:
        dist_registered = build_dist_registered(dist_pom)
        release_bundled = release_bundled_connectors(dist_pom)
        pm_jars = build_plugin_mapping_jars(plugin_mapping)
        pc_names = build_plugin_config_set(plugin_config)
    except (OSError, ValueError, ET.ParseError) as e:
        sys.exit(f"ERROR: {e}")

    # --- Check each connector ---
    errors = {}  # {connector: [missing or stale registrations]}
    if not diff_mode:
        # Catch misspelled artifact IDs and entries left behind after a connector is removed.
        known_modules = connectors_to_check.keys() | EXCLUDED_FROM_ALL
        for location, registered in (
            ("seatunnel-dist/pom.xml", dist_registered),
            ("plugin-mapping.properties", pm_jars),
            ("config/plugin_config", pc_names),
        ):
            for artifact_id in registered - known_modules:
                errors.setdefault(artifact_id, []).append(
                    f"{location} (references an unknown connector artifact)"
                )

    for artifact_id, connector_dir in sorted(connectors_to_check.items()):
        connector_errors = []

        # Check 1: parent pom.xml module declaration
        # Each connector must be declared as <module> in its parent directory's pom.xml.
        # Connectors discovered via os.walk but missing from the pom hierarchy
        # will be silently ignored by Maven (not compiled, not packaged).
        if not is_module_declared_in_parent_pom(connector_dir):
            connector_errors.append(
                "parent pom.xml (missing <module> entry; "
                "Maven will not compile this connector)"
            )

        # Check 2: seatunnel-dist/pom.xml scope=provided dependency
        # This controls whether the connector jar ends up in the dist connectors/ dir.
        if artifact_id not in dist_registered:
            connector_errors.append(
                "seatunnel-dist/pom.xml (missing <scope>provided</scope> dependency on the main "
                "connector JAR in project, seatunnel or release dependencies)"
            )

        # Check 3: plugin-mapping.properties name->jar mapping
        # Required for users to reference the connector by PluginName in job configs.
        if artifact_id not in pm_jars:
            connector_errors.append(
                "plugin-mapping.properties (missing name→jar mapping; "
                "users cannot reference this connector by name in job configs)"
            )

        # Check 4: The release must either ship the connector or list it for download.
        if artifact_id not in release_bundled and artifact_id not in pc_names:
            connector_errors.append(
                "config/plugin_config (missing entry for a connector not bundled in the release)"
            )

        if connector_errors:
            errors.setdefault(artifact_id, []).extend(connector_errors)

    # --- Print results ---
    if not errors:
        scope = " newly added" if diff_mode else ""
        print(
            f"OK: All {len(connectors_to_check)}{scope} connector module(s) "
            "pass all critical registration checks."
        )
        sys.exit(0)

    print("ERRORS: The following connectors are missing or invalid registrations.")
    print(
        "Each missing registration silently breaks a specific aspect of the connector."
    )
    print()

    for connector, locs in sorted(errors.items()):
        print(f"  {connector}:")
        for loc in locs:
            print(f"    ERROR: {loc}")
        print()

    print("-" * 70)
    print(f"Total connectors with registration errors: {len(errors)}")
    print()
    print("Fix guide:")
    print(
        "  1. seatunnel-connectors-v2/pom.xml: add <module>CONNECTOR_NAME</module>"
    )
    print(
        "  2. seatunnel-dist/pom.xml: add <dependency> with <scope>provided</scope>"
    )
    print(
        "  3. plugin-mapping.properties: add 'seatunnel.source.NAME = CONNECTOR_NAME'"
    )
    print(
        "     and/or 'seatunnel.sink.NAME = CONNECTOR_NAME'"
    )
    print(
        "  4. config/plugin_config: list CONNECTOR_NAME under --connectors-v2-- if not preinstalled"
    )
    sys.exit(1)


if __name__ == "__main__":
    main()
