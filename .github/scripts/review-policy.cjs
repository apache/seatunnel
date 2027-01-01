/*
 * Licensed to the Apache Software Foundation (ASF) under one or more
 * contributor license agreements.  See the NOTICE file distributed with
 * this work for additional information regarding copyright ownership.
 * The ASF licenses this file to You under the Apache License, Version 2.0
 * (the "License"); you may not use this file except in compliance with
 * the License.  You may obtain a copy of the License at
 *
 *    http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

const { execFileSync, spawnSync } = require('node:child_process');
const { mkdtempSync, rmSync, writeFileSync } = require('node:fs');
const { tmpdir } = require('node:os');
const path = require('node:path');
const { isDeepStrictEqual } = require('node:util');
const { branch, committerTeamId, minimumApprovals, readGroups } = require('./review-policy-config.cjs');

const statusContext = 'Review Policy';
const shaPattern = /^[0-9a-f]{40}$/;

// Only groups with exclusions need a separate git check-ignore invocation.
// Pool positive patterns so adding another such group costs no extra process.
function matchLists(groups) {
  const lists = [];
  const inclusions = [];
  for (const { patterns } of groups) {
    if (patterns.some(pattern => pattern.startsWith('!'))) {
      lists.push(patterns);
    } else {
      inclusions.push(...patterns);
    }
  }
  if (inclusions.length) lists.push(inclusions);
  return lists;
}

function touchesProtectedPath(files, groups = readGroups()) {
  const paths = files.flatMap(file => [file.filename, file.previous_filename].filter(Boolean));
  if (paths.length === 0) {
    return false;
  }
  const directory = mkdtempSync(path.join(tmpdir(), 'seatunnel-review-'));
  try {
    execFileSync('git', ['init', '--quiet', directory]);
    const input = paths.join('\0') + '\0';
    return matchLists(groups).some(patterns => {
      writeFileSync(path.join(directory, '.gitignore'), patterns.join('\n') + '\n');
      const result = spawnSync(
        'git',
        ['-C', directory, '-c', 'core.excludesFile=/dev/null', '-c', 'core.ignoreCase=false',
          'check-ignore', '--no-index', '--stdin', '-z'],
        { input, stdio: ['pipe', 'ignore', 'pipe'] },
      );
      if (result.error) {
        throw result.error;
      }
      if (result.status !== 0 && result.status !== 1) {
        throw new Error(`Unable to match review paths: ${result.stderr}`);
      }
      return result.status === 0;
    });
  } finally {
    rmSync(directory, { recursive: true, force: true });
  }
}

function isOpenOnDev(pull) {
  return pull.state === 'open' && pull.base.ref === branch && shaPattern.test(pull.head.sha);
}

async function readPull(github, repo, number) {
  const { data } = await github.rest.pulls.get({ ...repo, pull_number: number });
  return data;
}

async function resolveHeads(github, context) {
  const { repo, payload, eventName } = context;
  if (eventName === 'workflow_dispatch') {
    const number = Number(payload.inputs.pull_request);
    if (!Number.isSafeInteger(number) || number < 1) {
      throw new Error('Enter a positive pull request number.');
    }
    const pull = await readPull(github, repo, number);
    if (!isOpenOnDev(pull)) {
      throw new Error(`PR #${number} must be open and target ${branch}.`);
    }
    return [pull.head.sha];
  }

  const run = payload.workflow_run;
  if (!run) {
    return [];
  }
  if (run.event === 'pull_request_review' && run.path === '.github/workflows/approve-label-trigger.yml' &&
      payload.action === 'requested' && shaPattern.test(run.head_sha)) {
    // Review runs for fork PRs can report the base repository and an empty pull_requests list.
    return [run.head_sha];
  }
  if (run.event !== 'pull_request' || run.path !== '.github/workflows/review-policy-signal.yml' ||
      payload.action !== 'completed' || !['success', 'action_required'].includes(run.conclusion)) {
    return [];
  }

  // A merged close event can refer to the base branch. Use the PR head from the signal.
  // These SHAs only request a refresh. The evaluator checks open dev PRs and approvals itself.
  const match = /^Review policy: (opened|reopened|synchronize|edited|closed) ([0-9a-f]{40}) ([0-9a-f]{40}|none)$/
    .exec(run.display_title);
  if (!match) {
    return [];
  }
  const [, action, head, previousHead] = match;
  if (action === 'synchronize' && shaPattern.test(previousHead) &&
      previousHead !== '0'.repeat(40) && previousHead !== head) {
    return [head, previousHead];
  }
  return [head];
}

function isCommitterTeam(reviewer) {
  // GitHub can return the numeric team ID as a quoted decimal string.
  return reviewer?.type === 'Team' &&
    (reviewer.id === committerTeamId || reviewer.id === String(committerTeamId));
}

async function missingReviewGroups(github, repo) {
  const rules = await github.paginate('GET /repos/{owner}/{repo}/rules/branches/{branch}', {
    ...repo, branch, per_page: 100,
  });
  const reviewers = rules.filter(rule =>
    rule.type === 'pull_request' &&
    rule.ruleset_source_type === 'Repository' &&
    rule.ruleset_source === `${repo.owner}/${repo.repo}` &&
    rule.parameters?.dismiss_stale_reviews_on_push === true)
    .flatMap(rule => rule.parameters.required_reviewers ?? [])
    .filter(required => isCommitterTeam(required.reviewer) && required.minimum_approvals === minimumApprovals);
  // GitHub can return rulesets in any order. Within a group the order of
  // file patterns matters because a later exclusion can change the result.
  return readGroups()
    .filter(group => !reviewers.some(required => isDeepStrictEqual(required.file_patterns, group.patterns)))
    .map(group => group.name);
}

async function approvalResult(github, repo, pull, getMissingGroups) {
  const args = { ...repo, pull_number: pull.number, per_page: 100 };
  const files = await github.paginate(github.rest.pulls.listFiles, args);
  // GitHub lists at most 3,000 files. Use the protected-path policy if paths are missing.
  if (files.length === pull.changed_files && !touchesProtectedPath(files)) {
    return { state: 'success', description: `PR #${pull.number}: standard review` };
  }
  const missing = await getMissingGroups();
  if (missing.length) {
    // A PR can fix .asf.yaml while the base branch still lacks the active rules.
    return {
      state: 'error',
      description: `PR #${pull.number}: Check ASF sync on ${branch} for ${missing.join(', ')}`,
    };
  }
  // The merge box checks actual approvals. The status only checks the rules.
  return { state: 'success', description: `PR #${pull.number}: GitHub enforces two committer approvals` };
}

async function pullNumbersAtHead(github, repo, head) {
  // Commit statuses are shared by PRs with the same head, including separate fork branches.
  const numbers = new Set();
  let cursor = null;
  do {
    const result = await github.graphql(
      `query($owner: String!, $repo: String!, $branch: String!, $cursor: String) {
        repository(owner: $owner, name: $repo) {
          pullRequests(baseRefName: $branch, states: OPEN, first: 100, after: $cursor) {
            nodes { number headRefOid }
            pageInfo { hasNextPage endCursor }
          }
        }
      }`,
      { ...repo, branch, cursor },
    );
    const { nodes, pageInfo } = result.repository.pullRequests;
    for (const pull of nodes) {
      if (pull.headRefOid === head) {
        numbers.add(pull.number);
      }
    }
    cursor = pageInfo.hasNextPage ? pageInfo.endCursor : null;
  } while (cursor);
  return [...numbers].sort((left, right) => left - right);
}

async function evaluate(github, context, head) {
  const { repo, serverUrl, runId } = context;
  const targetUrl = `${serverUrl}/${repo.owner}/${repo.repo}/actions/runs/${runId}`;
  const publish = (state, description) => github.rest.repos.createCommitStatus({
    ...repo, sha: head, state, context: statusContext, target_url: targetUrl,
    // Keep the full list of groups in the workflow summary.
    description: description.length > 140 ? description.slice(0, 137) + '...' : description,
  });
  let missingGroups;
  const getMissingGroups = () => missingGroups ??= missingReviewGroups(github, repo);

  try {
    for (let attempt = 0; attempt < 3; attempt += 1) {
      const numbers = await pullNumbersAtHead(github, repo, head);
      if (numbers.length === 0) {
        return [];
      }
      const pulls = await Promise.all(numbers.map(number => readPull(github, repo, number)));
      if (pulls.some(pull => !isOpenOnDev(pull) || pull.head.sha !== head)) {
        continue;
      }
      const results = await Promise.all(pulls.map(pull => approvalResult(github, repo, pull, getMissingGroups)));
      const fresh = await Promise.all(numbers.map(number => readPull(github, repo, number)));
      const currentNumbers = await pullNumbersAtHead(github, repo, head);
      if (numbers.length !== currentNumbers.length ||
          numbers.some((number, index) => number !== currentNumbers[index]) ||
          fresh.some((pull, index) => !isOpenOnDev(pull) || pull.head.sha !== head ||
            pull.base.sha !== pulls[index].base.sha || pull.changed_files !== pulls[index].changed_files)) {
        continue;
      }

      // These are advisory head statuses. Never publish them to a merge-group commit.
      const result = results.find(result => result.state === 'error') ??
        (results.length === 1 ? results[0] : {
          state: 'success', description: 'Review rules available for all open dev PRs at this commit',
        });
      await publish(result.state, result.description);
      return results;
    }
    throw new Error('Open dev pull requests changed repeatedly during review policy evaluation.');
  } catch (error) {
    try {
      await publish('error', 'Review policy unavailable. Open the workflow run for details.');
    } catch (publishError) {
      throw new AggregateError([error, publishError], 'Could not evaluate or publish the review policy.');
    }
    throw error;
  }
}

module.exports = { approvalResult, evaluate, missingReviewGroups, resolveHeads, touchesProtectedPath };
