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

const assert = require('node:assert/strict');
const test = require('node:test');
const build = require('./build-status.cjs');

const repo = { owner: 'apache', repo: 'seatunnel' };
const head = {
  repo: { owner: { login: 'contributor' }, name: 'fork' },
  ref: 'fix/example', sha: 'a'.repeat(40),
};
const context = {
  repo,
  payload: { workflow_run: { head_repository: head.repo, head_branch: head.ref, head_sha: head.sha } },
};
const run = {
  id: 42, html_url: 'https://github.com/contributor/fork/actions/runs/42',
  event: 'push', head_branch: head.ref, head_sha: head.sha, run_attempt: 1,
  created_at: '2026-01-01T00:00:00Z', status: 'completed', conclusion: 'success',
};
const mirror = {
  id: 1, name: 'Build', app: { slug: 'github-actions' }, head_sha: head.sha,
  status: 'completed', conclusion: 'success',
  output: { title: 'Test results', text: JSON.stringify({ owner: 'contributor', repo: 'fork', run_id: 42 }) },
};

function fixture(checks = [], write = build.createWriteQueue(async () => {})) {
  const statuses = [];
  const updates = [];
  const runs = [run];
  const github = {
    paginate: async (method, params) => method(params),
    rest: {
      actions: {
        listWorkflowRuns: async params => {
          assert.equal(params.owner, 'contributor');
          assert.equal(params.repo, 'fork');
          assert.equal(params.workflow_id, 'build_main.yml');
          assert.equal(params.head_sha, head.sha);
          assert.equal(params.branch, head.ref);
          return { data: { workflow_runs: runs } };
        },
      },
      repos: {
        getCombinedStatusForRef: async () => ({ data: { statuses: statuses.slice(-1) } }),
        createCommitStatus: async status => statuses.push(status),
      },
      checks: {
        listForRef: async params => {
          assert.equal(params.filter, 'all');
          return checks.filter(check => check.name === params.check_name);
        },
        update: async params => {
          assert.equal(statuses.at(-1).context, 'Build');
          updates.push(params);
          const check = checks.find(item => item.id === params.check_run_id);
          check.name = params.name;
        },
      },
    },
  };
  const sync = (normalize = (_, current) => current) => build.sync(github, repo, head, normalize, write);
  return { github, runs, statuses, updates, sync };
}

test('the signal and successive syncs publish one Build status on the upstream head', async () => {
  const { github, sync, statuses } = fixture();
  await build.notify(github, context);
  await build.notify(github, context);
  await sync();
  assert.deepEqual(statuses, [{
    ...repo, sha: head.sha, context: 'Build', state: 'success',
    description: 'Fork Build (attempt 1): success', target_url: run.html_url,
  }]);
});

test('concurrent syncs pace status-only posts and every legacy patch across batches', async () => {
  let elapsed = 0;
  const write = build.createWriteQueue(async ms => { elapsed += ms; });
  const ordinary = fixture([], write);
  const migration = fixture([{ ...mirror }, { ...mirror, id: 2 }], write);
  const writes = [];
  for (const { github } of [ordinary, migration]) {
    const { repos, checks } = github.rest;
    const post = repos.createCommitStatus;
    const patch = checks.update;
    repos.createCommitStatus = async status => {
      writes.push(['POST', elapsed]);
      await post(status);
    };
    checks.update = async update => {
      writes.push(['PATCH', elapsed]);
      await patch(update);
    };
  }

  await Promise.all([ordinary.sync(), migration.sync()]);
  await Promise.all([ordinary.sync(), migration.sync()]);
  ordinary.runs[0] = { ...run, run_attempt: 2 };
  await ordinary.sync();
  assert.deepEqual(writes, [
    ['POST', 0], ['POST', 1000], ['PATCH', 2000], ['PATCH', 3000], ['POST', 4000],
  ]);
});

test('a failed write is reported to its caller and the next write still waits', async () => {
  const events = [];
  const write = build.createWriteQueue(async ms => { events.push(ms); });
  const failed = write(async () => {
    await Promise.resolve();
    events.push('failed');
    throw new Error('publish failed');
  });
  const next = write(() => events.push('next'));
  await assert.rejects(failed, /publish failed/);
  await next;
  assert.deepEqual(events, ['failed', 1000, 'next']);
});

test('recover a missed signal only from a matching push or dispatch, including a later rerun', async () => {
  const { runs, sync, statuses } = fixture();
  runs.splice(0, 1, { ...run, head_sha: 'b'.repeat(40) }, { ...run, head_branch: 'dev' },
    { ...run, event: 'pull_request' });
  await sync();
  assert.equal(statuses.length, 0);
  runs.push({ ...run, id: 43, event: 'workflow_dispatch', html_url: `${run.html_url}3`,
    created_at: '2026-01-02T00:00:00Z' });
  await sync();
  assert.equal(statuses[0].target_url, runs.at(-1).html_url);
  runs.push({ ...run, run_attempt: 2, run_started_at: '2026-01-03T00:00:00Z', status: 'pending' });
  await sync();
  assert.equal(statuses[1].target_url, run.html_url);
  assert.equal(statuses[1].state, 'pending');
});

test('follow a rerun through queued, running and normalized job results', async () => {
  const { runs, sync, statuses } = fixture();
  await sync();
  runs[0] = { ...run, run_attempt: 2, status: 'queued', conclusion: null };
  await sync();
  await sync(() => ({ status: 'in_progress' }));
  await sync(() => ({ status: 'completed', conclusion: 'timed_out' }));
  runs[0] = { ...run, run_attempt: 3, conclusion: 'failure' };
  await sync();
  assert.deepEqual(statuses.map(status => status.state), ['success', 'pending', 'pending', 'failure', 'failure']);
  assert.match(statuses[3].description, /attempt 2.*timed_out/);
  assert.match(statuses[4].description, /attempt 3.*failure/);
});

test('a jobs API error during a rerun cannot leave an old success in place', async () => {
  const { runs, sync, statuses } = fixture();
  const unavailable = async () => { throw new Error('jobs unavailable'); };
  await sync();
  runs[0] = { ...run, run_attempt: 2, status: 'queued', conclusion: null };
  await sync(unavailable);
  runs[0] = { ...run, run_attempt: 2, conclusion: 'cancelled' };
  await sync(unavailable);
  assert.deepEqual(statuses.map(status => status.state), ['success', 'pending', 'failure']);
});

test('a missing workflow blocks the PR until a manual build appears', async () => {
  const { github, runs, sync, statuses } = fixture();
  await sync();
  const lookup = github.rest.actions.listWorkflowRuns;
  github.rest.actions.listWorkflowRuns = async () => { throw Object.assign(new Error('missing'), { status: 404 }); };
  await sync();
  github.rest.actions.listWorkflowRuns = lookup;
  runs.pop();
  await sync();
  runs.push({ ...run, event: 'workflow_dispatch' });
  await sync();
  assert.deepEqual(statuses.map(status => status.state), ['success', 'error', 'success']);
  assert.match(statuses[1].description, /Workflow run detection failed/);
  assert.match(statuses[1].target_url, /fork\/actions\/workflows\/build_main.yml$/);
});

test('retire only identified old mirrors after publishing, including earlier attempts', async () => {
  const { sync, statuses, updates } = fixture([
    { ...mirror }, { ...mirror, id: 2, status: 'in_progress', conclusion: null },
    { ...mirror, id: 3, conclusion: 'action_required', output: { title: 'Workflow run detection failed' } },
    { ...mirror, id: 4, app: { slug: 'another-app' } }, { ...mirror, id: 5, output: {} },
    { ...mirror, id: 6, output: { title: 'Test results', text: 'invalid' } },
    { ...mirror, id: 7, output: { title: 'Test results', text: JSON.stringify({ owner: 'contributor', repo: 'fork', run_id: 42, extra: true }) } },
    { ...mirror, id: 8, output: { title: 'Test results', text: JSON.stringify({ owner: '', repo: 'fork', run_id: 42 }) } },
  ]);
  await sync();
  await sync();
  assert.equal(statuses.length, 1);
  assert.deepEqual(updates, [
    { ...repo, check_run_id: 1, name: 'Build (legacy)' },
    { ...repo, check_run_id: 2, name: 'Build (legacy)', status: 'completed', conclusion: 'neutral' },
    { ...repo, check_run_id: 3, name: 'Build (legacy)' },
  ]);
});

test('migrate a legacy mirror after a fork rename or switch while leaving unrelated checks alone', async () => {
  const renamed = fixture([{
    ...mirror, id: 10,
    output: { title: 'Test results', text: JSON.stringify({ owner: 'old-owner', repo: 'old-fork', run_id: 7 }) },
  }]);
  assert.equal(await renamed.sync(), 1);
  assert.deepEqual(renamed.statuses, [{
    ...repo, sha: head.sha, context: 'Build', state: 'success',
    description: 'Fork Build (attempt 1): success', target_url: run.html_url,
  }]);
  assert.deepEqual(renamed.updates, [{ ...repo, check_run_id: 10, name: 'Build (legacy)' }]);

  const unrelated = fixture([
    { ...mirror, id: 11, app: { slug: 'another-app' } },
    { ...mirror, id: 12, output: {} },
  ]);
  assert.equal(await unrelated.sync(), 0);
  assert.equal(unrelated.statuses.length, 0);
  assert.equal(unrelated.updates.length, 0);
});

test('retry partial migration without retiring a check early or duplicating the status', async () => {
  const { github, sync, statuses, updates } = fixture([{ ...mirror }]);
  const { repos, checks } = github.rest;
  const publish = repos.createCommitStatus;
  const rename = checks.update;
  repos.createCommitStatus = async () => { throw new Error('publish failed'); };
  await assert.rejects(sync(), /publish failed/);
  assert.equal(updates.length, 0);
  repos.createCommitStatus = publish;
  checks.update = async () => { throw new Error('rename failed'); };
  await assert.rejects(sync(), /rename failed/);
  checks.update = rename;
  await sync();
  assert.equal(statuses.length, 1);
  assert.equal(updates.length, 1);
});
