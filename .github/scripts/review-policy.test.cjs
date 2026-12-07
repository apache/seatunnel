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
const policy = require('./review-policy.cjs');

const head = 'a'.repeat(40);
const queued = 'b'.repeat(40);
const previous = 'c'.repeat(40);
const repo = { owner: 'apache', repo: 'seatunnel' };
const pull = { number: 42, state: 'open', user: { id: 1 }, base: { ref: 'dev' },
  head: { sha: head }, changed_files: 1 };
const engineFile = { filename: 'seatunnel-engine/seatunnel-engine-server/src/main/java/Job.java' };
const ordinaryFile = { filename: 'seatunnel-connectors-v2/connector-databend/src/main/java/Writer.java' };

function review(id, state = 'APPROVED', commit = head, type = 'User') {
  return { user: { id, login: `user${id}`, type }, state, commit_id: commit };
}

function fixture(config = {}) {
  const writes = [];
  const cursors = [];
  const github = {
    paginate: async (method, args) => (await method(args)).data,
    graphql: async (_query, { cursor }) => {
      cursors.push(cursor);
      const nodes = (config.associated || []).map(number => ({ number, headRefOid: head }));
      const page = config.associated && !cursor ?
        { nodes: [], pageInfo: { hasNextPage: true, endCursor: 'page-two' } } :
        { nodes, pageInfo: { hasNextPage: false, endCursor: null } };
      return { repository: { pullRequests: page } };
    },
    rest: {
      pulls: {
        get: async ({ pull_number }) => ({ data: { ...pull, number: pull_number } }),
        list: async () => ({ data: [pull] }),
        listFiles: async () => ({ data: config.files || [engineFile] }),
        listReviews: async ({ pull_number }) => ({ data: config.reviews?.[pull_number] || [] }),
      },
      git: {
        listMatchingRefs: async ({ ref }) => ({ data: ref.endsWith('/pr-42-') ?
          [{ object: { sha: queued } }] : [] }),
      },
      repos: {
        getCollaboratorPermissionLevel: async ({ username }) => {
          if (config.permissionError) throw config.permissionError;
          return { data: { role_name: ['user2', 'user3'].includes(username) ? 'committers' : 'triage' } };
        },
        createCommitStatus: async status => writes.push([status.sha, status.state, status.description]),
      },
    },
  };
  return { github, writes, cursors };
}

test('production engine and core connector changes require two reviews, even with docs', () => {
  for (const filename of [
    engineFile.filename,
    'seatunnel-translation/seatunnel-translation-flink/seatunnel-translation-flink-20/src/main/java/FlinkReader.java',
    'seatunnel-core/seatunnel-spark-starter/seatunnel-spark-3.5-starter/src/main/bin/launch.sh',
    'seatunnel-api/src/main/java/Sink.java',
    'seatunnel-connectors-v2/connector-jdbc/src/main/java/org/apache/seatunnel/connectors/seatunnel/jdbc/internal/JdbcOutputFormat.java',
    '.github/workflows/new-workflow.yml',
    '.github/actions/example/action.yml',
    '.asf.yaml',
  ]) {
    assert.equal(policy.touchesProtectedPath([{ filename: 'docs/readme.md' }, { filename }]), true, filename);
  }
});

test('ordinary connector, test, UI, and JDBC validation paths retain the standard review', () => {
  assert.equal(policy.touchesProtectedPath([
    ordinaryFile,
    { filename: 'seatunnel-engine/seatunnel-engine-client/src/test/java/ClientTest.java' },
    { filename: 'seatunnel-engine/seatunnel-engine-ui/pom.xml' },
    { filename: 'seatunnel-connectors-v2/connector-jdbc/src/main/java/org/apache/seatunnel/connectors/seatunnel/jdbc/config/JdbcSourceTableConfig.java' },
  ]), false);
  assert.equal(policy.touchesProtectedPath([{ ...ordinaryFile, previous_filename: engineFile.filename }]), true);
});

test('count each human once and ignore stale or withdrawn approvals and the PR author', () => {
  assert.deepEqual(policy.currentApprovers([
    review(1), review(2), review(2), review(2, 'COMMENTED'), review(3, 'APPROVED', previous),
    review(4), review(4, 'DISMISSED'), review(5, 'APPROVED', head, 'Bot'),
    review(6), review(6, 'CHANGES_REQUESTED'),
  ], pull), ['user2']);
});

test('require two current committers for core work and for incomplete file lists', async () => {
  for (const [reviews, state] of [
    [[review(2)], 'failure'],
    [[review(2), review(4)], 'failure'],
    [[review(2), review(3)], 'success'],
    [[review(2), review(3), review(3, 'DISMISSED')], 'failure'],
  ]) {
    const { github } = fixture({ reviews: { 42: reviews } });
    assert.equal((await policy.approvalResult(github, repo, pull)).state, state);
  }
  const { github } = fixture({ files: [ordinaryFile] });
  assert.equal((await policy.approvalResult(github, repo, pull)).state, 'success');
  assert.equal((await policy.approvalResult(github, repo, { ...pull, changed_files: 3001 })).state, 'failure');
});

test('resolve trusted PR, review, queue, and manual events to the same PR head', async () => {
  const { github } = fixture();
  const resolve = (action, event, path, head_branch, head_sha) => policy.resolveScope(github, {
    repo, eventName: 'workflow_run',
    payload: { action, workflow_run: { event, path, head_branch, head_sha,
      head_repository: { full_name: 'apache/seatunnel', owner: { login: 'apache' } } } },
  });
  const expected = { head, numbers: [42] };
  assert.deepEqual(await resolve('completed', 'pull_request', '.github/workflows/pr-signal.yml', 'topic', head), expected);
  assert.deepEqual(await resolve('requested', 'pull_request_review', '.github/workflows/approve-label-trigger.yml', 'topic', head), expected);
  assert.deepEqual(await resolve('completed', 'merge_group', '.github/workflows/merge_queue.yml',
    `gh-readonly-queue/dev/pr-42-${previous}`, queued), expected);
  assert.equal(await resolve('completed', 'merge_group', '.github/workflows/merge_queue.yml',
    `gh-readonly-queue/releases/pr-42-${previous}`, queued), undefined);
  assert.equal(await resolve('completed', 'pull_request', '.github/workflows/other.yml', 'topic', head), undefined);
  assert.deepEqual(await policy.resolveScope(github, { repo, eventName: 'workflow_dispatch',
    payload: { inputs: { pull_request: '42' } } }), expected);
});

test('recheck both the PR head and active merge queue when a second approval is withdrawn', async () => {
  const reviews = { 42: [review(2), review(3)] };
  const { github, writes } = fixture({ reviews });
  const scope = { head, numbers: [42] };
  await policy.evaluate(github, { repo }, scope);
  reviews[42].push(review(3, 'DISMISSED'));
  await policy.evaluate(github, { repo }, scope);
  assert.deepEqual(writes.map(([sha, state]) => [sha, state]), [
    [head, 'pending'], [queued, 'pending'], [head, 'success'], [queued, 'success'],
    [head, 'pending'], [queued, 'pending'], [head, 'failure'], [queued, 'failure'],
  ]);
});

test('a second PR at the same head cannot reuse the first PR approvals', async () => {
  const { github, writes, cursors } = fixture({
    associated: [43], reviews: { 42: [review(2), review(3)], 43: [review(2)] },
  });
  await policy.evaluate(github, { repo }, { head, numbers: [42] });
  assert.deepEqual(cursors, [null, 'page-two']);
  assert.deepEqual(writes.slice(-2), [
    [head, 'failure', 'PR #43: 1/2 current committer approvals'],
    [queued, 'failure', 'PR #43: 1/2 current committer approvals'],
  ]);
});

test('an API error fails closed instead of accepting unknown reviewer permissions', async () => {
  const { github, writes } = fixture({
    reviews: { 42: [review(2), review(3)] }, permissionError: new Error('API unavailable'),
  });
  await assert.rejects(policy.evaluate(github, { repo }, { head, numbers: [42] }), /API unavailable/);
  assert.deepEqual(writes.slice(-2).map(([, state]) => state), ['error', 'error']);
});
