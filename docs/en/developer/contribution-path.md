---
title: Contribution Path
---

# Contribution Path

## Why This Page Exists

New contributors usually do not fail because SeaTunnel lacks extension points. They fail because the entry path is scattered:

- setup is in one page
- connector development is in another page
- community contact points are in README and FAQ
- architecture references are spread across several sections

This page gives a stable onboarding path.

## Who This Page Is For

Use this page if you want to:

- fix a documentation issue
- contribute a connector or transform
- investigate and fix a performance problem
- fix a bug
- understand where to ask questions before opening a PR

## Start With the Smallest Valid Entry

Do not begin by trying to understand the whole repository. Start from the contribution type closest to your goal.

### Documentation Contribution

Best first steps:

- fix broken links
- improve quick start wording
- align config docs with real connector options
- add missing English and Chinese documentation together

Start here:

- [Getting Started Overview](../getting-started/overview.md)
- [Job Configuration Guide](../getting-started/job-configuration-guide.md)
- [Docs Format Specification](./docs-format-specification.md)

### Connector Contribution

Best first steps:

- fix one connector option or doc mismatch
- add a small missing capability to an existing connector
- add a new source or sink only after studying one similar connector

Start here:

- [How to Create Your Connector](./how-to-create-your-connector.md)
- [Source Connector Development](./source-connector-development.md)
- [Sink Connector Development](./sink-connector-development.md)

### Transform Contribution

Best first steps:

- improve one existing transform option or example
- fix one focused schema or CDC-related transform behavior
- add a new transform only after studying a similar implementation

Start here:

- [Contribute Transform-V2 Plugins](./contribute-transform-v2-guide.md)
- [Transform Plugin System](../architecture/transform-plugin-system.md)
- [Transforms Catalog](../transforms/overview.md)

### Performance Contribution

Best first steps:

- start from an observed problem or measured regression, not an arbitrary hot-looking method
- discuss the workload, evidence, and expected benefit with the community before substantial implementation
- contribute a reproducible benchmark before submitting the optimization

Start here:

- [Contribute Performance Improvements](./contribute-performance-guide.md)
- [Zeta Benchmark](../engines/zeta/benchmark.md)

### Code or Architecture Contribution

Best first steps:

- reproduce a specific bug
- add a focused test
- study the smallest relevant module before editing the engine

Start here:

- [Set Up Develop Environment](./setup.md)
- [Architecture Overview](../architecture/overview.md)
- [Core API Design](../architecture/core-api-design.md)

## Recommended Contribution Flow

For most contributors, the shortest safe path is:

1. read the user-facing docs for the feature you want to change
2. reproduce the current behavior locally
3. find one similar implementation in the repository
4. make the smallest change that solves one problem
5. update `docs/en` and `docs/zh` if users will notice the change

This is usually better than starting with a broad refactor.

## Where to Ask Questions

Use these channels depending on the kind of question:

- [GitHub Issues](https://github.com/apache/seatunnel/issues) for concrete bugs, proposals, and tracking
- [dev mailing list](https://lists.apache.org/list.html?dev@seatunnel.apache.org) for longer design discussions and project-wide decisions

If you are unsure where to ask, start with an issue describing the concrete problem and what you already checked.

## What Maintainers Usually Need From You

A contribution is much easier to review when it includes:

- a clear problem statement
- the smallest affected scope
- exact config names and examples
- tests or a clear reason why tests are not practical
- matching documentation updates in English and Chinese

For code contributions, avoid mixing unrelated cleanup with the real fix.

### Review policy on `dev`

The one-approval baseline, `Build` and the merge queue still apply. Each `Review - <group>` ruleset requires two approvals from the same ASF-managed team (`apache/seatunnel-committers`) when a PR touches a protected path in that group. GitHub dismisses stale approvals on reviewable pushes. The project team's merge queue fallback cannot bypass the team review rules.

Protected paths include production code and startup configuration for Zeta, Flink and Spark adapters and launchers, shared runtime APIs, selected read, write, recovery and commit paths in JDBC, Kafka, MySQL CDC, and the shared CDC and file modules. The PostgreSQL family includes PostgreSQL and openGauss CDC, the shared PostgreSQL CDC base, and the JDBC dialects and any catalogs for PostgreSQL (including legacy mode), openGauss, Kingbase, HighGo, Greenplum, CockroachDB, Aurora DSQL, and Redshift. ASF rulesets, CI workflows and actions, and the review policy files also count as protected. Ordinary connector changes, documentation, most tests, and the Zeta Web UI use the existing approval rule.

For protected PRs or incomplete file lists, the advisory `Review Policy` status checks all groups against the active rules on `dev`. It reports missing or mismatched groups and fails if it cannot read the rules. Check the GitHub merge box for actual approvals. No membership-token secret is needed.

If `Review Policy` says `Check ASF sync on dev`, compare the groups listed in the workflow summary with the active rulesets on `dev`. A PR that fixes `.asf.yaml` can pass its policy tests while the live check still reports an error. After the fix merges, check the ASF sync notifications and refresh the status on any affected open PR by running **SeaTunnel review policy** with its PR number.

#### Maintaining protected paths

Edit `.github/review-policy-paths`. Each header such as `# [Engine]` starts an independent ruleset. GitHub allows up to 15 patterns per required reviewer, including exclusions. Keep each `!` exclusion after the paths it excludes in the same group. If a group would exceed the limit, split it by responsibility.

List each inclusion only once across the file. Repeat a shared exclusion once in each group that needs it. For example, if you split Engine production code and POM files into separate groups, put `!seatunnel-engine/seatunnel-engine-ui/**` after the inclusions in both groups. It counts toward each group's limit.

Run these commands from the repository root and commit the path list and the generated `.asf.yaml` together.

```shell
node .github/scripts/review-policy-config.cjs --write
node .github/scripts/review-policy-config.cjs --check
node --test .github/scripts/review-policy.test.cjs
```

The generator replaces only the marked team review block. The policy tests detect stale output. After ASF syncs the merged configuration, verify the rules on `dev` with a protected fork PR, a PR spanning multiple groups and an ordinary PR. Check that the same two Committer approvals satisfy the matching groups, stale approvals are dismissed and the queue and its fallback still work.

## Understand Backend CI Coverage

The required Backend `Build` on a pull request mirrors the `push` workflow run in the PR head repository, which is usually the contributor's fork. It is not a separate full-matrix run in the base repository.

The workflow selects jobs as follows:

- pushes in the Apache repository to `dev`, `main`, `master`, and numeric release branches such as `2.3.13-release` force the full API-triggered backend matrix
- broad API-impacting changes, including API, core, common, format, translation, and root build changes, trigger the full API matrix
- changes under `seatunnel-transforms-v2/**` run the unit-test job (all modules), the installer check, the `transform-v2-it` shards on every engine, `engine-v2-it`, the Kafka connector canary and the dependency license check instead of the full API matrix; no other connector integration-test shard runs. Changes under `seatunnel-e2e/seatunnel-transforms-v2-e2e/**` alone run only the `transform-v2-it` shards. The scheduled full run on `dev` still covers every connector suite
- connector-only changes use changed-module detection to select integration-test shards; when the unit-test job is selected, it still verifies all modules
- engine changes keep their existing engine and connector integration-test paths
- fork pushes that only change `.github/workflows/**`, `tools/update_modules_check/**`, `seatunnel-dist/**`, or `bin/install-plugin.sh` do not trigger every connector integration-test shard by themselves; the full unit-test job can still run when a changed module requires it
- if the CI scope helper fails or returns an invalid result, the workflow falls back to full API coverage

Check the jobs listed under the Backend `Build` before assuming that a green result includes every connector integration-test shard.

### If the Build check reports "Workflow run detection failed"

This means no `Build` workflow run was found in your fork for the PR head commit — it is not a test failure. Recover as follows:

1. **Actions disabled in the fork.** Open the **Actions** tab of your fork: if it shows an enable button or a billing banner (Actions can be disabled account-wide by a billing or spending-limit hold), resolve that first — while Actions is disabled, no build runs in the fork at all.
2. **GitHub did not create a run for your push.** Select the **Build** workflow in your fork's **Actions** tab, click **Run workflow**, and pick the PR branch. The scheduled `Update build status workflow` links the run back to the PR `Build` check within 15 minutes. Alternatively, push an empty commit: `git commit --allow-empty -m "Trigger CI" && git push`.
3. **Branch based on an old `dev`.** Rebase onto the latest `dev` and push again.

If a run exists in your fork but the check stays failed or queued for more than 15 minutes, ask a committer to run the `Update build status workflow` manually from the repository's **Actions** tab.

## Good First Contribution Shapes

These contribution shapes tend to land faster:

- improve one doc page and sync `en` + `zh`
- fix one connector option validation issue
- add one missing example or error message
- add one focused unit or E2E test for an existing bug

These contribution shapes tend to need more context:

- changing engine scheduling behavior
- large connector refactors
- changing public config names or defaults

## Contribution Roles in Practice

In day-to-day project work, the most relevant progression is simple:

- users report issues and gaps
- contributors submit fixes and improvements
- long-term contributors may later become more involved in reviews and project direction

For a new contributor, the important point is not the formal role name. It is whether your change is clear, focused, and easy to verify.

## Recommended Reading Path

Pick one path based on your goal:

- docs path: [Docs Format Specification](./docs-format-specification.md) -> [Getting Started Overview](../getting-started/overview.md)
- connector path: [How to Create Your Connector](./how-to-create-your-connector.md) -> [Source Connector Development](./source-connector-development.md) or [Sink Connector Development](./sink-connector-development.md)
- transform path: [Contribute Transform-V2 Plugins](./contribute-transform-v2-guide.md) -> [Transform Plugin System](../architecture/transform-plugin-system.md)
- performance path: [Contribute Performance Improvements](./contribute-performance-guide.md) -> [Zeta Benchmark](../engines/zeta/benchmark.md)
- engine path: [Set Up Develop Environment](./setup.md) -> [Architecture Overview](../architecture/overview.md)
