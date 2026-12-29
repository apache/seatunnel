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

const { setTimeout: sleep } = require('node:timers/promises');

const contextName = 'Build';

// Share one queue across all PRs and pages in an updater run. Reads can run in
// parallel, but leave a second between a write finishing and the next starting.
function createWriteQueue(wait = sleep) {
  let tail;
  return write => {
    const ready = tail ? tail.then(() => wait(1000)) : Promise.resolve();
    const result = ready.then(write);
    // Report failures to the submitting PR while allowing the next PR to proceed.
    tail = result.catch(() => {});
    return result;
  };
}

const enqueueWrite = createWriteQueue();

// Both push and manual builds can exist for the same SHA. Follow the latest run
// on the PR branch, including a contributor's recovery after a missed push.
async function findRun(github, head) {
  try {
    const { data } = await github.rest.actions.listWorkflowRuns({
      owner: head.repo.owner.login,
      repo: head.repo.name,
      workflow_id: 'build_main.yml',
      branch: head.ref,
      head_sha: head.sha,
      per_page: 100,
    });
    const matches = data.workflow_runs.filter(run => run.head_sha === head.sha && run.head_branch === head.ref
      && (run.event === 'push' || run.event === 'workflow_dispatch'));
    // Rerunning an older workflow keeps its original creation time.
    return matches.sort((a, b) => Date.parse(b.run_started_at || b.created_at)
      - Date.parse(a.run_started_at || a.created_at))[0];
  } catch (error) {
    if (error.status === 404) return;
    throw error;
  }
}

async function currentStatus(github, repo, sha) {
  const { data } = await github.rest.repos.getCombinedStatusForRef({ ...repo, ref: sha, per_page: 100 });
  return data.statuses.find(status => status.context.toLowerCase() === contextName.toLowerCase());
}

function buildStatus(head, run, result) {
  if (!run) {
    return {
      state: 'error',
      description: 'Workflow run detection failed. Enable Actions and run Build on the PR branch in your fork.',
      target_url: `https://github.com/${head.repo.owner.login}/${head.repo.name}/actions/workflows/build_main.yml`,
    };
  }
  const completed = result.status === 'completed';
  const outcome = completed ? result.conclusion : result.status;
  let state = 'pending';
  if (completed) {
    // Preserve the conclusions GitHub accepts for required checks.
    state = ['success', 'neutral', 'skipped'].includes(outcome) ? 'success' : 'failure';
  }
  return {
    state,
    description: `Fork Build (attempt ${run.run_attempt}): ${outcome}`,
    target_url: run.html_url,
  };
}

// A commit status is independent of the Actions suite GitHub happens to select
// for a manually created check. Avoid appending an identical status every tick.
async function publish(github, repo, sha, previous, next, write = enqueueWrite) {
  if (previous?.state === next.state && previous.description === next.description
      && previous.target_url === next.target_url) {
    return;
  }
  await write(() => github.rest.repos.createCommitStatus({ ...repo, sha, context: contextName, ...next }));
  console.log(`Published ${contextName} for ${sha}: ${next.state} (${next.description})`);
}

async function notify(github, context) {
  const signal = context.payload.workflow_run;
  const head = { repo: signal.head_repository, ref: signal.head_branch, sha: signal.head_sha };
  const deadline = Date.now() + 60000;
  let run;
  do {
    try {
      run = await findRun(github, head);
    } catch (error) {
      console.warn(`Build lookup for ${head.sha} failed: ${error.message}`);
    }
    if (run || Date.now() >= deadline) break;
    await sleep(5000);
  } while (true);

  // Approval of a first-time contributor can deliver the signal twice. Leave
  // an existing status to the updater, which also examines reusable jobs.
  const previous = await currentStatus(github, context.repo, head.sha);
  if (!previous) {
    await publish(github, context.repo, head.sha, previous, buildStatus(head, run, run));
  }
}

function isLegacyMirror(check, head) {
  if (check.name !== contextName || check.head_sha !== head.sha || check.app?.slug !== 'github-actions') {
    return false;
  }
  if (check.output?.title === 'Workflow run detection failed') {
    return check.conclusion === 'action_required';
  }
  if (check.output?.title !== 'Test results' || !check.output.text) return false;
  try {
    const metadata = JSON.parse(check.output.text);
    if (!metadata || typeof metadata !== 'object' || Array.isArray(metadata)) return false;
    // Match the legacy mirror payload schema instead of the current head repo so
    // a renamed fork or re-push from another fork still migrates cleanly.
    const keys = Object.keys(metadata);
    return keys.length === 3
      && typeof metadata.owner === 'string' && metadata.owner.length > 0
      && typeof metadata.repo === 'string' && metadata.repo.length > 0
      && Number.isSafeInteger(metadata.run_id) && metadata.run_id > 0;
  } catch {
    return false;
  }
}

async function sync(github, repo, head, normalizeWorkflowRun, write = enqueueWrite) {
  const previous = await currentStatus(github, repo, head.sha);
  const checks = await github.paginate(github.rest.checks.listForRef, {
    ...repo, ref: head.sha, check_name: contextName, filter: 'all', per_page: 100,
  });
  const mirrors = checks.filter(check => isLegacyMirror(check, head));
  const run = await findRun(github, head);
  // A missed notification can be recovered from an exact fork run. Leave
  // unrelated checks and PRs still waiting for their first signal alone.
  if (!previous && !mirrors.length && (!run || checks.length)) return 0;

  let result = run;
  if (run) {
    const params = { owner: head.repo.owner.login, repo: head.repo.name, run_id: run.id };
    try {
      result = await normalizeWorkflowRun(params, run);
    } catch (error) {
      // A queued or cancelled rerun must supersede any previous success even
      // if the jobs or annotations endpoint is temporarily unavailable.
      console.warn(`Using ${run.status} for ${run.html_url}: ${error.message}`);
    }
  }
  await publish(github, repo, head.sha, previous, buildStatus(head, run, result), write);

  // GitHub requires both a check and a status if they share a required name.
  // Publish first, then retire only our old mirrors. A retry finishes any partial migration.
  for (const check of mirrors) {
    const update = { ...repo, check_run_id: check.id, name: 'Build (legacy)' };
    if (check.status !== 'completed') {
      update.status = 'completed';
      update.conclusion = 'neutral';
    }
    await write(() => github.rest.checks.update(update));
  }
  return mirrors.length;
}

module.exports = { notify, sync, createWriteQueue };
