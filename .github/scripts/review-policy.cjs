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
const { copyFileSync, mkdtempSync, rmSync } = require('node:fs');
const { tmpdir } = require('node:os');
const path = require('node:path');

const branch = 'dev';
const statusContext = 'Review Policy';
const committerTeam = 'seatunnel-committers';
const policyFile = path.join(__dirname, '..', 'review-policy-paths');
const shaPattern = /^[0-9a-f]{40}$/;

function touchesProtectedPath(files) {
  const paths = files.flatMap(file => [file.filename, file.previous_filename].filter(Boolean));
  if (paths.length === 0) {
    return false;
  }
  const directory = mkdtempSync(path.join(tmpdir(), 'seatunnel-review-'));
  try {
    execFileSync('git', ['init', '--quiet', directory]);
    copyFileSync(policyFile, path.join(directory, '.gitignore'));
    const result = spawnSync(
      'git',
      ['-C', directory, '-c', 'core.excludesFile=/dev/null', '-c', 'core.ignoreCase=false',
        'check-ignore', '--no-index', '--stdin', '-z'],
      { input: paths.join('\0') + '\0', stdio: ['pipe', 'ignore', 'pipe'] },
    );
    if (result.error) {
      throw result.error;
    }
    if (result.status !== 0 && result.status !== 1) {
      throw new Error(`Unable to match review paths: ${result.stderr}`);
    }
    return result.status === 0;
  } finally {
    rmSync(directory, { recursive: true, force: true });
  }
}

function currentApprovers(reviews, pull) {
  const latestDecisions = new Map();
  for (const review of reviews) {
    const user = review.user;
    if (!user || user.type !== 'User' || user.id === pull.user?.id) {
      continue;
    }
    // The API returns reviews in chronological order. A comment is not a new decision.
    if (['APPROVED', 'CHANGES_REQUESTED', 'DISMISSED'].includes(review.state)) {
      latestDecisions.set(user.id, review);
    }
  }
  return [...latestDecisions.values()]
    .filter(review => review.state === 'APPROVED' && review.commit_id === pull.head.sha)
    .map(review => review.user.id);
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
  if (!run || !shaPattern.test(run.head_sha)) {
    return [];
  }
  if (run.event === 'pull_request_review' && run.path === '.github/workflows/approve-label-trigger.yml' &&
      payload.action === 'requested') {
    // Review runs for fork PRs can report the base repository and an empty pull_requests list.
    return [run.head_sha];
  }
  if (run.event !== 'pull_request' || run.path !== '.github/workflows/review-policy-signal.yml' ||
      payload.action !== 'completed' || !['success', 'action_required'].includes(run.conclusion)) {
    return [];
  }

  // The previous SHA only requests a refresh. The evaluator independently checks open dev PRs
  // and their current approvals before publishing anything, regardless of the signal contents.
  const match = /^Review policy: (opened|reopened|synchronize|edited|closed) ([0-9a-f]{40}|none)$/
    .exec(run.display_title);
  if (!match) {
    return [];
  }
  const previousHead = match[2];
  if (match[1] === 'synchronize' && shaPattern.test(previousHead) &&
      previousHead !== '0'.repeat(40) && previousHead !== run.head_sha) {
    return [run.head_sha, previousHead];
  }
  return [run.head_sha];
}

async function readCommitters(apiUrl, token) {
  if (!token) {
    return null;
  }
  const url = new URL(`orgs/apache/teams/${committerTeam}/members`, `${apiUrl}/`);
  const ids = new Set();
  for (let page = 1; ; page += 1) {
    url.search = new URLSearchParams({ per_page: '100', page: String(page) });
    const response = await fetch(url, {
      headers: { Accept: 'application/vnd.github+json', Authorization: `Bearer ${token}` },
      redirect: 'error',
      signal: AbortSignal.timeout(10_000),
    });
    if (!response.ok) {
      throw new Error(`Could not read the SeaTunnel Committer team: HTTP ${response.status}.`);
    }
    const members = await response.json();
    for (const member of members) {
      ids.add(member.id);
    }
    if (members.length < 100) {
      return ids;
    }
  }
}

async function approvalResult(github, repo, pull, getCommitters) {
  const args = { ...repo, pull_number: pull.number, per_page: 100 };
  const files = await github.paginate(github.rest.pulls.listFiles, args);
  // GitHub lists at most 3,000 files. Use the protected-path policy if paths are missing.
  if (files.length === pull.changed_files && !touchesProtectedPath(files)) {
    return { state: 'success', description: `PR #${pull.number}: standard review` };
  }
  const committers = await getCommitters();
  if (!committers) {
    return { state: 'error', description: `PR #${pull.number}: Committer team access is not configured` };
  }
  const reviews = await github.paginate(github.rest.pulls.listReviews, args);
  const count = currentApprovers(reviews, pull).filter(id => committers.has(id)).length;
  return {
    state: count >= 2 ? 'success' : 'failure',
    description: `PR #${pull.number}: ${count}/2 current committer approvals`,
  };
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

async function evaluate(github, context, head, loadCommitters) {
  const { repo, serverUrl, runId } = context;
  const targetUrl = `${serverUrl}/${repo.owner}/${repo.repo}/actions/runs/${runId}`;
  const publish = (state, description) => github.rest.repos.createCommitStatus({
    ...repo, sha: head, state, context: statusContext, description, target_url: targetUrl,
  });
  let committers;
  const getCommitters = () => committers ??= loadCommitters();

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
      const results = await Promise.all(pulls.map(pull => approvalResult(github, repo, pull, getCommitters)));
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
        results.find(result => result.state === 'failure') ??
        (results.length === 1 ? results[0] : {
          state: 'success', description: 'All open dev PRs at this commit meet the review policy',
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

module.exports = { approvalResult, currentApprovers, evaluate, readCommitters, resolveHeads, touchesProtectedPath };
