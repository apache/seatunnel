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
const { readFileSync } = require('node:fs');
const { join } = require('node:path');
const test = require('node:test');

const workflow = readFileSync(join(__dirname, '../workflows/update_build_status.yml'), 'utf8');
const inlineScript = workflow.match(/^ {10}script: \|\r?\n([\s\S]+)$/m);
assert.ok(inlineScript, 'The workflow must contain its github-script step');
const AsyncFunction = Object.getPrototypeOf(async function () {}).constructor;
const updateBuild = new AsyncFunction('github', 'context', 'core', 'console', inlineScript[1]);

async function syncBuild(workflowRun, requestJobs, requestAnnotations) {
  const runParams = { owner: 'fork', repo: 'seatunnel', run_id: 123 };
  const patches = [];
  const warnings = [];
  const errors = [];
  const github = {
    async request(route, params) {
      switch (route) {
        case 'GET /search/issues':
          return { data: { items: [{ number: 42 }] } };
        case 'GET /repos/{owner}/{repo}/pulls/{pull_number}':
          return { data: { number: 42, head: { sha: 'test-head' } } };
        case 'GET /repos/{owner}/{repo}/commits/{ref}/check-runs':
          return {
            data: {
              total_count: 1,
              check_runs: [{
                id: 1, name: 'Build', status: 'in_progress',
                output: { text: JSON.stringify(runParams) },
              }],
            },
          };
        case 'GET /repos/{owner}/{repo}/actions/runs/{run_id}':
          return { data: workflowRun };
        case 'GET /repos/{owner}/{repo}/actions/runs/{run_id}/jobs':
          return { data: { jobs: await requestJobs(params) } };
        case 'GET /repos/{owner}/{repo}/check-runs/{check_run_id}/annotations':
          return { data: await requestAnnotations(params) };
        case 'PATCH /repos/{owner}/{repo}/check-runs/{check_run_id}':
          patches.push(params);
          return {};
        default:
          assert.fail(`Unexpected GitHub route ${route}`);
      }
    },
  };

  await updateBuild(
    github,
    { repo: { owner: 'apache', repo: 'seatunnel' } },
    { warning: (message) => warnings.push(message) },
    { log() {}, error: (message) => errors.push(message) },
  );
  return { patches, warnings, errors };
}

const cancelledRun = { status: 'completed', conclusion: 'cancelled' };

test('publishes a cancelled run when the job lookup returns 502', async () => {
  const { patches, warnings } = await syncBuild(cancelledRun, () => {
    throw Object.assign(new Error('Bad Gateway'), { status: 502 });
  });
  assert.equal(patches.length, 1);
  assert.equal(patches[0].status, 'completed');
  assert.equal(patches[0].conclusion, 'cancelled');
  assert.equal(warnings.length, 1);
  assert.match(warnings[0], /workflow run 123: Bad Gateway/);
});

test('finds failures on later job pages before publishing the Build result', async () => {
  const pages = [];
  const { patches } = await syncBuild(cancelledRun, ({ page, per_page }) => {
    pages.push([page, per_page]);
    return page === 1
      ? Array.from({ length: per_page }, () => ({ status: 'completed', conclusion: 'success' }))
      : [{ status: 'completed', conclusion: 'failure' }];
  });
  assert.deepEqual(pages, [[1, 30], [2, 30]]);
  assert.equal(patches.length, 1);
  assert.equal(patches[0].conclusion, 'failure');
});

test('leaves the pending check alone when jobs for a queued run cannot be read', async () => {
  const { patches, errors } = await syncBuild({ status: 'queued', conclusion: null }, () => {
    throw new Error('Bad Gateway');
  });
  assert.deepEqual(patches, []);
  assert.deepEqual(errors, ['  Skip PR #42: workflow jobs lookup failed']);
});

test('publishes the terminal child result if timeout annotations cannot be read', async () => {
  const { patches, warnings } = await syncBuild(
    { status: 'queued', conclusion: null },
    () => [{ id: 7, status: 'completed', conclusion: 'cancelled' }],
    ({ check_run_id }) => {
      assert.equal(check_run_id, 7);
      throw Object.assign(new Error('Annotation lookup failed'), { status: 502 });
    },
  );
  assert.equal(patches.length, 1);
  assert.equal(patches[0].status, 'completed');
  assert.equal(patches[0].conclusion, 'cancelled');
  assert.match(warnings[0], /workflow run 123: Annotation lookup failed/);
});
