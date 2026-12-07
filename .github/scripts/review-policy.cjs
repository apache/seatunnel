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
const queuePrefix = `gh-readonly-queue/${branch}/pr-`;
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
    if (!user || user.type !== 'User' || user.id === pull.user.id) {
      continue;
    }
    // The API returns reviews in chronological order. A comment is not a new decision.
    if (['APPROVED', 'CHANGES_REQUESTED', 'DISMISSED'].includes(review.state)) {
      latestDecisions.set(user.id, review);
    }
  }
  return [...latestDecisions.values()]
    .filter(review => review.state === 'APPROVED' && review.commit_id === pull.head.sha)
    .map(review => review.user.login);
}

function isOpenOnDev(pull) {
  return pull.state === 'open' && pull.base.ref === branch && shaPattern.test(pull.head.sha);
}

async function readPull(github, repo, number) {
  const { data } = await github.rest.pulls.get({ ...repo, pull_number: number });
  return data;
}

async function resolveScope(github, context) {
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
    return { head: pull.head.sha, numbers: [number] };
  }

  const run = payload.workflow_run;
  if (!run || !shaPattern.test(run.head_sha)) {
    return;
  }
  if (run.event === 'merge_group' && run.path === '.github/workflows/merge_queue.yml' &&
      payload.action === 'completed') {
    const match = /^gh-readonly-queue\/dev\/pr-(\d+)-[a-f0-9]{40}$/.exec(run.head_branch);
    if (!match || run.head_repository?.full_name !== `${repo.owner}/${repo.repo}`) {
      return;
    }
    const number = Number(match[1]);
    const pull = await readPull(github, repo, number);
    if (isOpenOnDev(pull)) {
      return { head: pull.head.sha, numbers: [number] };
    }
    return;
  }

  const prSignal = run.event === 'pull_request' && run.path === '.github/workflows/pr-signal.yml' &&
    payload.action === 'completed' && run.conclusion !== 'skipped';
  const reviewSignal = run.event === 'pull_request_review' &&
    run.path === '.github/workflows/approve-label-trigger.yml' && payload.action === 'requested';
  const owner = run.head_repository?.owner?.login;
  if ((!prSignal && !reviewSignal) || !owner || !run.head_branch) {
    return;
  }
  const pulls = await github.paginate(github.rest.pulls.list, {
    ...repo, state: 'open', base: branch, head: `${owner}:${run.head_branch}`, per_page: 100,
  });
  const numbers = pulls.filter(pull => isOpenOnDev(pull) && pull.head.sha === run.head_sha)
    .map(pull => pull.number);
  if (numbers.length > 0) {
    return { head: run.head_sha, numbers };
  }
}

async function isCommitter(github, repo, username) {
  try {
    const { data } = await github.rest.repos.getCollaboratorPermissionLevel({ ...repo, username });
    return data.role_name === 'committers';
  } catch (error) {
    if (error.status === 404) {
      return false;
    }
    throw error;
  }
}

async function approvalResult(github, repo, pull) {
  const args = { ...repo, pull_number: pull.number, per_page: 100 };
  const files = await github.paginate(github.rest.pulls.listFiles, args);
  // GitHub lists at most 3,000 files. Require two approvals if some paths cannot be checked.
  if (files.length === pull.changed_files && !touchesProtectedPath(files)) {
    return { state: 'success', description: `PR #${pull.number}: standard review` };
  }
  const reviews = await github.paginate(github.rest.pulls.listReviews, args);
  const approvers = currentApprovers(reviews, pull);
  const eligible = await Promise.all(approvers.map(username => isCommitter(github, repo, username)));
  const count = eligible.filter(Boolean).length;
  return {
    state: count >= 2 ? 'success' : 'failure',
    description: `PR #${pull.number}: ${count}/2 current committer approvals`,
  };
}

async function pullNumbersAtHead(github, repo, scope) {
  // Commit statuses are shared by PRs with the same head. Evaluate every open dev PR at that head.
  // The commit-to-PR REST endpoint can omit open PRs from forks.
  const numbers = new Set(scope.numbers);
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
      if (pull.headRefOid === scope.head) {
        numbers.add(pull.number);
      }
    }
    cursor = pageInfo.hasNextPage ? pageInfo.endCursor : null;
  } while (cursor);
  return [...numbers];
}

async function evaluate(github, context, scope) {
  const { repo } = context;
  const targets = new Set();
  const publish = (shas, state, description) => Promise.all([...shas].map(sha =>
    github.rest.repos.createCommitStatus({ ...repo, sha, state, context: statusContext, description }),
  ));
  async function markPending(shas) {
    const newTargets = [...new Set(shas)].filter(sha => !targets.has(sha));
    await publish(newTargets, 'pending', 'Checking current pull request approvals');
    newTargets.forEach(sha => targets.add(sha));
  }
  async function markQueuePending(numbers) {
    const refs = await Promise.all(numbers.map(number => github.rest.git.listMatchingRefs({
      ...repo, ref: `heads/${queuePrefix}${number}-`,
    })));
    await markPending(refs.flatMap(({ data }) => data.map(ref => ref.object.sha)));
  }

  // Invalidate the existing result promptly, including queue commits on review events.
  await markPending([scope.head]);
  try {
    await markQueuePending(scope.numbers);
    const numbers = await pullNumbersAtHead(github, repo, scope);
    const pulls = (await Promise.all(numbers.map(number => readPull(github, repo, number))))
      .filter(pull => isOpenOnDev(pull) && pull.head.sha === scope.head);
    if (pulls.length === 0) {
      return;
    }
    await markQueuePending(pulls.map(pull => pull.number).filter(number => !scope.numbers.includes(number)));
    const results = await Promise.all(pulls.map(pull => approvalResult(github, repo, pull)));
    const fresh = await Promise.all(pulls.map(pull => readPull(github, repo, pull.number)));
    if (fresh.some(pull => !isOpenOnDev(pull) || pull.head.sha !== scope.head)) {
      return;
    }
    const failure = results.find(result => result.state === 'failure');
    const result = failure || (results.length === 1 ? results[0] : {
      state: 'success', description: 'All applicable review requirements are satisfied',
    });
    await publish(targets, result.state, result.description);
  } catch (error) {
    await publish(targets, 'error', 'Review policy could not be evaluated. Rerun the check.');
    throw error;
  }
}

module.exports = { approvalResult, currentApprovers, evaluate, resolveScope, touchesProtectedPath };
