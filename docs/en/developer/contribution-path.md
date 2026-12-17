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

### Advisory review policy on `dev`

The existing approval, `Build`, and merge queue rules continue to apply. The advisory `Review Policy` status reports whether two SeaTunnel Committers have approved the current PR head for a protected change. The status does not affect merge eligibility. It is published to PR heads, and the existing merge queue continues to use its own checks.

Protected paths include production code and startup configuration for Zeta, Flink and Spark adapters and launchers, shared runtime APIs, selected read, write, recovery and commit paths in JDBC, Kafka, MySQL CDC, and the shared CDC and file modules. The PostgreSQL family includes PostgreSQL and openGauss CDC, the shared PostgreSQL CDC base, and the JDBC dialects and any catalogs for PostgreSQL (including legacy mode), openGauss, Kingbase, HighGo, Greenplum, CockroachDB, Aurora DSQL, and Redshift. ASF rulesets, CI workflows and actions, and the review policy files also count as protected. Ordinary connector changes, documentation, most tests, and the Zeta Web UI use the existing approval rule.

The workflow uses the ASF-managed SeaTunnel Committer team to count approvals. Repository maintainers must configure the `REVIEW_POLICY_MEMBERS_TOKEN` Actions secret with read access to that team's membership for protected PRs to receive a count. A missing secret or inaccessible roster produces an unavailable report. To refresh any open `dev` PR, run **SeaTunnel review policy** with its PR number. The status is event-driven per PR head, so a change to the team membership alone does not re-evaluate an unchanged head: run that manual refresh for the affected open `dev` PRs after the Committer roster changes, otherwise the advisory count can keep reporting the earlier roster until the next review event.

During the advisory rollout, check that a protected fork PR refreshes after approval and dismissal and that ordinary PRs remain under the existing rule. Refresh existing open PRs using the same workflow. Any future enforcement change needs separate validation of current approvals at merge time, including the merge queue and the project team's fallback.

## Understand Backend CI Coverage

The required Backend `Build` on a pull request mirrors the `push` workflow run in the PR head repository, which is usually the contributor's fork. It is not a separate full-matrix run in the base repository.

The workflow selects jobs as follows:

- pushes in the Apache repository to `dev`, `main`, `master`, and numeric release branches such as `2.3.13-release` force the full API-triggered backend matrix
- broad API-impacting changes, including API, core, common, format, transform, translation, and root build changes, trigger the full API matrix
- connector-only changes use changed-module detection to select integration-test shards; when the unit-test job is selected, it still verifies all modules
- connector integration tests run as the single `connector-it` matrix job (JDK 11 and 17 legs for the all-connectors, JDBC, dedicated-connector, and updated-modules shards); the `changes` job emits only the selected legs, so unselected shards never consume a runner, and a failed leg still fails the `Build` check
- a full push-triggered connector run keeps only the JDK 17 legs, because a capped full matrix cannot finish between pushes that cancel each other (`cancel-in-progress`); the scheduled run keeps both JDKs, and scoped connector changes always keep both
- every matrix job sets `max-parallel` to stay within the ASF GitHub Actions limit of 20 concurrent jobs (15 recommended across matrices): in a full run on `apache/seatunnel` the jobs after `sanity-check` peak at 20 concurrent jobs (7 singletons plus 13 matrix-capped legs, where the cap limits simultaneous legs rather than how many legs are created). `connector-it` is capped at 4 on `apache/seatunnel` and 20 in forks, which do not share the ASF runner pool, and `tools/update_modules_check` tests enforce the budget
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
