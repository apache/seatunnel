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
const { existsSync, readFileSync } = require('node:fs');
const path = require('node:path');
const test = require('node:test');
const { parseGroups, readGroups, renderConfiguration } = require('./review-policy-config.cjs');
const policy = require('./review-policy.cjs');

const groups = readGroups();
const head = 'a'.repeat(40);
const previous = 'b'.repeat(40);
const repo = { owner: 'apache', repo: 'seatunnel' };
const context = { repo, serverUrl: 'https://github.com', runId: 123 };
const runUrl = 'https://github.com/apache/seatunnel/actions/runs/123';
const pull = {
  number: 42, state: 'open', user: { id: 1 },
  base: { ref: 'dev', sha: 'c'.repeat(40) }, head: { sha: head }, changed_files: 1,
};
const engineFile = { filename: 'seatunnel-engine/seatunnel-engine-server/src/main/java/Job.java' };
const ordinaryFile = { filename: 'seatunnel-connectors-v2/connector-databend/src/main/java/Writer.java' };
const patterns = readFileSync(path.join(__dirname, '..', 'review-policy-paths'), 'utf8')
  .split(/\r?\n/).filter(line => line.trim() && !line.trimStart().startsWith('#'));

function nativeRule(filePatterns) {
  return {
    type: 'pull_request', ruleset_source_type: 'Repository', ruleset_source: 'apache/seatunnel',
    parameters: {
      dismiss_stale_reviews_on_push: true,
      required_reviewers: [{
        reviewer: { id: 5467871, type: 'Team' },
        minimum_approvals: 2, file_patterns: [...filePatterns],
      }],
    },
  };
}

function nativeRules() {
  return groups.map(group => nativeRule(group.patterns));
}

function fixture(config = {}) {
  const writes = [];
  const cursors = [];
  const pulls = new Map([[42, pull]]);
  const github = {
    paginate: async (method, args) => {
      if (typeof method === 'string') {
        assert.equal(method, 'GET /repos/{owner}/{repo}/rules/branches/{branch}');
        assert.deepEqual(args, { ...repo, branch: 'dev', per_page: 100 });
        config.onReadRules?.();
        return config.rules ?? nativeRules();
      }
      return (await method(args)).data;
    },
    graphql: async (_query, args) => {
      assert.equal(args.branch, 'dev');
      cursors.push(args.cursor);
      const nodes = [...pulls.values()]
        .filter(pull => pull.state === 'open' && pull.base.ref === 'dev')
        .map(pull => ({ number: pull.number, headRefOid: pull.head.sha }));
      const page = config.paginateHeads && !args.cursor ?
        { nodes: [], pageInfo: { hasNextPage: true, endCursor: 'page-two' } } :
        { nodes, pageInfo: { hasNextPage: false, endCursor: null } };
      return { repository: { pullRequests: page } };
    },
    rest: {
      pulls: {
        get: async ({ pull_number }) => ({ data: pulls.get(pull_number) }),
        listFiles: async ({ pull_number }) => {
          config.onReadFiles?.(pull_number, pulls);
          return { data: config.files?.[pull_number] ?? [engineFile] };
        },
      },
      repos: {
        createCommitStatus: async status => {
          writes.push(status);
          config.onPublish?.(status);
        },
      },
    },
  };
  return { github, writes, cursors, pulls };
}

function resolve(github, action, workflowRun) {
  return policy.resolveHeads(github, {
    ...context, eventName: 'workflow_run',
    payload: { action, workflow_run: { head_sha: head, ...workflowRun } },
  });
}

test('accept new groups and count exclusions toward the 15-pattern limit', () => {
  const includes = Array.from({ length: 14 }, (_, index) => `module/${index}/**`);
  const first = `# [Module]\n${includes.join('\n')}\n!module/0/docs/**`;
  const source = `${first}\n\n# [New module]\n# Production files\nnew/src/main/**`;
  assert.deepEqual(parseGroups(source.replaceAll('\n', '\r\n')), [
    { name: 'Module', patterns: [...includes, '!module/0/docs/**'] },
    { name: 'New module', patterns: ['new/src/main/**'] },
  ]);
  assert.throws(() => parseGroups(`${first}\nmodule/15/**`), /Module exceeds 15/);
});

test('reject ambiguous or incomplete review groups before generating rules', () => {
  for (const [source, error] of [
    ['# comment', /No review groups/],
    ['a/**', /outside a review group/],
    ['# [A', /Invalid review group/],
    ['# [A ]\na/**', /Invalid review group/],
    ['# [A]\n# [B]\nb/**', /Empty review group/],
    ['# [A]\na/**\n# [A]\nb/**', /Duplicate review group/],
    ['# [A]\na/**\n# [B]\na/**', /Duplicate review pattern/],
    ['# [A]\na/**\n!a/ui/**\n!a/ui/**', /Duplicate review pattern/],
    ['# [A]\n a/**', /whitespace/],
    ['# [A]\na/**\n!', /Empty exclusion/],
    ['# [A]\n!a/ui/**\na/**', /same group/],
    ['# [A]\na/**\n# [B]\nb/**\n!a/ui/**', /same group/],
    ['# [A]\n/a/**\n!/b/ui/**', /same group/],
  ]) {
    assert.throws(() => parseGroups(source), error);
  }
});

test('keep valid gitignore exclusions after wildcard, unanchored and rooted inclusions', () => {
  const ui = 'seatunnel-engine/seatunnel-engine-ui/pom.xml';
  const server = 'seatunnel-engine/seatunnel-engine-server/pom.xml';
  for (const [include, exclude] of [
    ['**/pom.xml', '!seatunnel-engine/seatunnel-engine-ui/**'],
    ['seatunnel-*/**/pom.xml', '!seatunnel-engine/seatunnel-engine-ui/**'],
    ['pom.xml', '!seatunnel-engine/seatunnel-engine-ui/**'],
    ['/seatunnel-engine/**/pom.xml', '!seatunnel-engine/seatunnel-engine-ui/**'],
    ['seatunnel-engine/**/pom.xml', '!/seatunnel-engine/seatunnel-engine-ui/**'],
    ['seatunnel-engine/**/pom.xml', '!**/seatunnel-engine-ui/**'],
  ]) {
    const groups = parseGroups(`# [POM]\n${include}\n${exclude}`);
    assert.deepEqual(groups[0].patterns, [include, exclude]);
    assert.equal(policy.touchesProtectedPath([{ filename: ui }], groups), false, exclude);
    assert.equal(policy.touchesProtectedPath([{ filename: server }], groups), true, include);
  }
});

test('keep a shared UI exclusion in each group when splitting Engine source and POM rules', () => {
  const exclude = '!seatunnel-engine/seatunnel-engine-ui/**';
  const split = parseGroups([
    '# [Engine source]', 'seatunnel-engine/**/src/main/**', exclude,
    '# [Engine POM]', 'seatunnel-engine/**/pom.xml', exclude,
  ].join('\n'));
  for (const file of ['src/main/App.java', 'pom.xml']) {
    const ui = { filename: `seatunnel-engine/seatunnel-engine-ui/${file}` };
    const server = { filename: `seatunnel-engine/seatunnel-engine-server/${file}` };
    assert.equal(policy.touchesProtectedPath([ui], split), false, ui.filename);
    assert.equal(policy.touchesProtectedPath([server], split), true, server.filename);
  }
});

test('an exclusion in one group cannot cancel another group', () => {
  const overlapping = parseGroups(
    '# [Launch]\napp/ui/src/main/Launch.java\n# [Runtime]\napp/**/src/main/**\n!app/ui/**');
  assert.equal(policy.touchesProtectedPath([{ filename: 'app/ui/src/main/Launch.java' }], overlapping), true);
  assert.equal(policy.touchesProtectedPath([{ filename: 'app/ui/src/main/Other.java' }], overlapping), false);
  assert.equal(policy.touchesProtectedPath([{ filename: 'app/server/src/main/Other.java' }], overlapping), true);
});

test('protect real startup and recovery paths, core source, and policy implementation', () => {
  for (const filename of [
    engineFile.filename,
    'seatunnel-translation/seatunnel-translation-flink/seatunnel-translation-flink-20/src/main/java/FlinkReader.java',
    'seatunnel-core/seatunnel-spark-starter/seatunnel-spark-3.5-starter/src/main/bin/launch.sh',
    'seatunnel-api/src/main/java/Sink.java',
    'seatunnel-connectors-v2/connector-jdbc/src/main/java/org/apache/seatunnel/connectors/seatunnel/jdbc/internal/JdbcOutputFormat.java',
    'config/seatunnel-env.sh', 'config/seatunnel-env.cmd',
    'config/jvm_options', 'config/jvm_client_options', 'config/jvm_master_options', 'config/jvm_worker_options',
    'config/log4j2.properties', 'config/log4j2_client.properties',
    'seatunnel-connectors-v2/connector-kafka/src/main/java/org/apache/seatunnel/connectors/seatunnel/kafka/state/KafkaSourceState.java',
    'seatunnel-connectors-v2/connector-jdbc/src/main/java/org/apache/seatunnel/connectors/seatunnel/jdbc/state/JdbcSinkState.java',
    '.github/workflows/review-policy-signal.yml',
    '.github/actions/example/action.yml',
    '.github/scripts/review-policy.test.cjs',
    '.github/scripts/review-policy-config.cjs',
    '.asf.yaml',
  ]) {
    assert.equal(policy.touchesProtectedPath([{ filename }]), true, filename);
  }
});

test('keep ordinary connectors, runtime tests, sample configs and UI on the baseline', () => {
  for (const filename of [
    ordinaryFile.filename,
    'seatunnel-engine/seatunnel-engine-client/src/test/java/ClientTest.java',
    'seatunnel-engine/seatunnel-engine-ui/pom.xml',
    'config/v2.batch.config.template',
    'seatunnel-connectors-v2/connector-jdbc/src/main/java/org/apache/seatunnel/connectors/seatunnel/jdbc/config/JdbcSourceTableConfig.java',
  ]) {
    assert.equal(policy.touchesProtectedPath([{ filename }]), false, filename);
  }
  assert.equal(policy.touchesProtectedPath([{ ...ordinaryFile, previous_filename: engineFile.filename }]), true);
});

test('include PostgreSQL-family JDBC and CDC production paths in the native rule', () => {
  const root = path.join(__dirname, '..', '..');
  const jdbc = 'seatunnel-connectors-v2/connector-jdbc/src/main/java/org/apache/seatunnel/connectors/seatunnel/jdbc';
  const cdc = 'seatunnel-connectors-v2/connector-cdc';
  const cdcJava = 'src/main/java/org/apache/seatunnel/connectors/seatunnel/cdc';
  for (const filename of [
    `${jdbc}/internal/dialect/psql/PostgresDialect.java`,
    `${jdbc}/internal/dialect/psqllow/PostgresLowDialect.java`,
    `${jdbc}/catalog/psql/PostgresCatalog.java`,
    `${jdbc}/internal/dialect/opengauss/OpenGaussDialect.java`,
    `${jdbc}/catalog/kingbase/KingbaseCatalog.java`,
    `${jdbc}/catalog/highgo/HighGoCatalog.java`,
    `${jdbc}/internal/dialect/greenplum/GreenplumDialectFactory.java`,
    `${jdbc}/internal/dialect/cockroachdb/CockroachDBDialect.java`,
    `${jdbc}/internal/dialect/dsql/DsqlDialect.java`,
    `${jdbc}/internal/dialect/redshift/RedshiftTypeConverter.java`,
    `${cdc}/connector-cdc-postgres/${cdcJava}/postgres/config/PostgresSourceConfigFactory.java`,
    `${cdc}/connector-cdc-opengauss/${cdcJava}/opengauss/OpengaussIncrementalSource.java`,
    `${cdc}/connector-cdc-pg-base/${cdcJava}/pgbase/config/PgBaseSourceConfigFactory.java`,
    ...['postgres', 'opengauss', 'pg-base'].map(moduleName => `${cdc}/connector-cdc-${moduleName}/pom.xml`),
  ]) {
    assert.ok(existsSync(path.join(root, filename)), filename);
    assert.equal(policy.touchesProtectedPath([{ filename }]), true, filename);
  }

  for (const filename of [
    `${jdbc}/internal/dialect/mysql/MysqlDialect.java`,
    `${cdc}/connector-cdc-postgres/src/test/java/io/debezium/connector/postgresql/RelationAwarePostgresSchemaTest.java`,
    'docs/en/connectors/source/PostgreSQL-CDC.md',
  ]) {
    assert.ok(existsSync(path.join(root, filename)), filename);
    assert.equal(policy.touchesProtectedPath([{ filename }]), false, filename);
  }
});

test('match all native groups in any order and report incomplete ASF synchronization', async () => {
  const missing = rules => policy.missingReviewGroups(fixture({ rules }).github, repo);
  const names = groups.map(group => group.name);
  assert.deepEqual(await missing([{ type: 'merge_queue' }, ...nativeRules().reverse()]), []);
  assert.deepEqual(await missing([]), names);
  assert.deepEqual(await missing([nativeRule(patterns)]), names);
  const partial = nativeRules().slice(1);
  assert.deepEqual(await missing([...partial, partial[0]]), [names[0]]);
  assert.deepEqual(await missing(nativeRules().slice(2)), names.slice(0, 2));
});

test('accept only the numeric committer team ID or its exact decimal string', async () => {
  const rules = nativeRules();
  const { github } = fixture({ rules });
  const reviewer = rules[0].parameters.required_reviewers[0].reviewer;
  for (const id of [5467871, '5467871']) {
    reviewer.id = id;
    assert.deepEqual(await policy.missingReviewGroups(github, repo), []);
  }
  for (const id of ['5467872', '05467871', '5467871 ', [5467871]]) {
    reviewer.id = id;
    assert.deepEqual(await policy.missingReviewGroups(github, repo), [groups[0].name]);
  }
});

test('refresh the same PR against live rules before, during and after ASF synchronization', async () => {
  // The Merge Queue baseline can be active even when the team rules failed to sync.
  const baseline = nativeRule([]);
  delete baseline.parameters.required_reviewers;
  baseline.parameters.required_approving_review_count = 1;
  const rules = [baseline];
  const { github, writes } = fixture({ rules, files: { 42: [{ filename: '.asf.yaml' }] } });
  const [first, ...others] = nativeRules();
  const before = await policy.evaluate(github, context, head);
  assert.match(before[0].description, /Check ASF sync on dev/);
  assert.ok(before[0].description.endsWith(groups.map(group => group.name).join(', ')));
  rules.push(...others);
  const partial = await policy.evaluate(github, context, head);
  assert.equal(partial[0].description, `PR #42: Check ASF sync on dev for ${groups[0].name}`);
  rules.push(first);
  await policy.evaluate(github, context, head);
  assert.deepEqual(writes.map(status => status.state), ['error', 'error', 'success']);
  assert.ok(writes.every(status => status.sha === head && status.description.length <= 140));
});

test('reject a group with the wrong source, team, approval settings or ordered patterns', async () => {
  for (const change of [
    rule => { rule.type = 'other'; },
    rule => { rule.parameters.required_reviewers = []; },
    rule => { rule.ruleset_source_type = 'Organization'; },
    rule => { rule.ruleset_source = 'someone/seatunnel'; },
    rule => { rule.parameters.dismiss_stale_reviews_on_push = false; },
    rule => { rule.parameters.required_reviewers[0].reviewer.id = 42; },
    rule => { rule.parameters.required_reviewers[0].reviewer.type = 'User'; },
    rule => { rule.parameters.required_reviewers[0].minimum_approvals = 1; },
    rule => { rule.parameters.required_reviewers[0].file_patterns.pop(); },
    rule => { rule.parameters.required_reviewers[0].file_patterns.reverse(); },
  ]) {
    const rules = nativeRules();
    const index = groups.findIndex(group => group.name === 'Engine');
    change(rules[index]);
    const { github } = fixture({ rules });
    assert.deepEqual(await policy.missingReviewGroups(github, repo), ['Engine']);
  }
});

test('check native rules only for protected or incomplete file lists', async () => {
  const { github } = fixture({ files: { 42: [ordinaryFile] } });
  const unavailable = async () => ['Engine'];
  assert.deepEqual(await policy.approvalResult(github, repo, pull, () => assert.fail('Unexpected rule lookup')),
    { state: 'success', description: 'PR #42: standard review' });
  const incomplete = { ...pull, changed_files: 3001 };
  assert.deepEqual(await policy.approvalResult(github, repo, incomplete, unavailable),
    { state: 'error', description: 'PR #42: Check ASF sync on dev for Engine' });
  assert.equal((await policy.approvalResult(github, repo, incomplete, async () => [])).state, 'success');
  const protectedFixture = fixture();
  assert.deepEqual(await policy.approvalResult(protectedFixture.github, repo, pull, async () => []),
    { state: 'success', description: 'PR #42: GitHub enforces two committer approvals' });
});

test('resolve review events by SHA when GitHub reports the base repo for a fork PR', async () => {
  const { github, writes } = fixture();
  const heads = await resolve(github, 'requested', {
    event: 'pull_request_review', path: '.github/workflows/approve-label-trigger.yml',
    head_repository: { full_name: 'apache/seatunnel', owner: { login: 'apache' } },
    head_branch: 'contributor-branch', pull_requests: [],
  });
  assert.deepEqual(heads, [head]);
  await policy.evaluate(github, context, heads[0]);
  assert.deepEqual(writes.map(({ sha, state, description, target_url }) =>
    [sha, state, description, target_url]), [
    [head, 'success', 'PR #42: GitHub enforces two committer approvals', runUrl],
  ]);
});

test('refresh close and retarget events and both SHAs on a push, ignoring skipped and unrelated runs',
  async () => {
    const { github } = fixture();
    const lifecycle = {
      event: 'pull_request', path: '.github/workflows/review-policy-signal.yml', conclusion: 'success',
    };
    for (const action of ['opened', 'reopened', 'closed', 'edited']) {
      assert.deepEqual(await resolve(github, 'completed', {
        ...lifecycle, display_title: `Review policy: ${action} ${head} none`,
      }), [head]);
    }
    assert.deepEqual(await resolve(github, 'completed', {
      ...lifecycle, head_sha: previous, display_title: `Review policy: closed ${head} none`,
    }), [head]);
    assert.deepEqual(await resolve(github, 'completed', {
      ...lifecycle, display_title: `Review policy: synchronize ${head} ${previous}`,
    }), [head, previous]);
    assert.deepEqual(await resolve(github, 'completed', {
      ...lifecycle, display_title: `Review policy: edited ${head} none`, conclusion: 'skipped',
    }), []);
    assert.deepEqual(await resolve(github, 'completed', {
      ...lifecycle, display_title: `Review policy: ignored ${head} none`,
    }), []);
    assert.deepEqual(await resolve(github, 'completed', {
      ...lifecycle, display_title: `Review policy: edited ${head} none`, path: '.github/workflows/pr-signal.yml',
    }), []);
    assert.deepEqual(await resolve(github, 'completed', {
      ...lifecycle, display_title: `Review policy: opened ${head} none`, event: 'merge_group',
      path: '.github/workflows/merge_queue.yml',
    }), []);
    assert.deepEqual(await policy.resolveHeads(github, {
      ...context, eventName: 'workflow_dispatch', payload: { inputs: { pull_request: '42' } },
    }), [head]);
  });

test('reevaluate a surviving shared-head PR after a sibling closes or retargets during assessment',
  async () => {
    for (const change of [{ state: 'closed' }, { base: { ref: 'release' } }, { head: { sha: previous } }]) {
      let transition = false;
      let ruleReads = 0;
      const { github, writes, cursors, pulls } = fixture({
        paginateHeads: true,
        onReadRules() { ruleReads += 1; },
        onReadFiles(number, knownPulls) {
          if (number === 43 && !transition) {
            transition = true;
            knownPulls.set(43, { ...pull, number: 43, ...change });
          }
        },
      });
      pulls.set(43, { ...pull, number: 43 });
      await policy.evaluate(github, context, head);
      assert.deepEqual(cursors.slice(0, 2), [null, 'page-two']);
      assert.equal(ruleReads, 1);
      assert.deepEqual(writes.map(({ state, description }) => [state, description]),
        [['success', 'PR #42: GitHub enforces two committer approvals']]);
    }
  });

test('publish the strictest result for open PRs sharing a SHA and do nothing when none remain', async () => {
  const { github, writes, pulls } = fixture({ rules: [], files: { 42: [ordinaryFile] } });
  pulls.set(43, { ...pull, number: 43 });
  const results = await policy.evaluate(github, context, head);
  assert.equal(writes[0].state, 'error');
  assert.match(writes[0].description, /^PR #43: Check ASF sync on dev for /);
  assert.ok(writes[0].description.length <= 140);
  assert.ok(results[1].description.endsWith(groups.map(group => group.name).join(', ')));
  pulls.clear();
  assert.deepEqual(await policy.evaluate(github, context, head), []);
  assert.equal(writes.length, 1);
});

test('report a native rules or status API failure without leaving a pending commit status', async () => {
  const { github, writes } = fixture({
    onPublish(status) {
      if (status.state === 'success') {
        throw new Error('Status API unavailable');
      }
    },
  });
  const unavailable = fixture({ onReadRules() { throw new Error('Rules unavailable'); } });
  await assert.rejects(policy.evaluate(unavailable.github, context, head), /Rules unavailable/);
  await assert.rejects(policy.evaluate(github, context, head), /Status API unavailable/);
  assert.deepEqual(unavailable.writes.map(({ state, target_url }) => [state, target_url]), [['error', runUrl]]);
  assert.deepEqual(writes.map(({ state, target_url }) => [state, target_url]),
    [['success', runUrl], ['error', runUrl]]);
});

test('replace only the marked block and refuse missing, reversed or duplicate markers', () => {
  const begin = '    # BEGIN GENERATED TEAM REVIEWS';
  const end = '    # END GENERATED TEAM REVIEWS';
  const prefix = `    - name: Merge Queue\r\n${begin}\r\n`;
  const suffix = `${end}\r\n  protected_branches: {}`;
  const updated = renderConfiguration(`${prefix}    stale\r\n${suffix}`, parseGroups('# [New]\nnew/**'));
  assert.ok(updated.startsWith(prefix) && updated.endsWith(suffix));
  assert.match(updated, /name: Review - New\r\n/);
  assert.doesNotMatch(updated, /    stale\r\n/);
  for (const lines of [[], [begin], [end], [end, begin], [begin, begin, end], [begin, end, end]]) {
    assert.throws(() => renderConfiguration(lines.join('\n'), groups), /markers/);
  }
});

test('keep the generated rules and advisory check in sync while preserving Build and the queue', () => {
  const root = path.join(__dirname, '..', '..');
  const configuration = readFileSync(path.join(root, '.asf.yaml'), 'utf8').replaceAll('\r\n', '\n');
  assert.equal(renderConfiguration(configuration, groups), configuration,
    'Run node .github/scripts/review-policy-config.cjs --write');
  const blocks = [...configuration.matchAll(/file_patterns:\n((?: +- ".*"\n)+)/g)];
  const observed = blocks.map(block => block[1].trimEnd().split('\n')
    .map(line => JSON.parse(line.trim().slice(2))));
  assert.deepEqual(observed, groups.map(group => group.patterns));
  assert.deepEqual(observed.flat(), patterns);
  const [queue, rest] = configuration.split('    # BEGIN GENERATED TEAM REVIEWS');
  const [generated] = rest.split('    # END GENERATED TEAM REVIEWS');
  assert.match(queue, /name: Merge Queue/);
  assert.match(queue, /required_approving_review_count: 1/);
  assert.match(queue, /context: Build/);
  assert.match(queue, /type: merge_queue/);
  assert.doesNotMatch(generated, /actor_id: 19408713/);
  for (const field of [
    'actor_id: 118420, actor_type: Team, bypass_mode: always',
    'include: [refs/heads/dev]', 'dismiss_stale_reviews_on_push: true',
    'required_approving_review_count: 0', 'reviewer: {id: 5467871, type: Team}', 'minimum_approvals: 2',
  ]) {
    assert.equal(generated.split(field).length - 1, groups.length, field);
  }
  assert.doesNotMatch(configuration, /context: Review Policy/);
  assert.match(readFileSync(path.join(root, '.github/workflows/review-policy.yml'), 'utf8'),
    /\/\.github\/scripts\/review-policy-config\.cjs/);
  assert.match(readFileSync(path.join(root, '.github/workflows/pr-signal.yml'), 'utf8'),
    /types: \[opened, reopened, synchronize\]/);
});
