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

const { readFileSync, writeFileSync } = require('node:fs');
const path = require('node:path');

const branch = 'dev';
const committerTeamId = 5467871; // apache/seatunnel-committers
const minimumApprovals = 2;
const maxPatterns = 15; // GitHub counts negations against the per-reviewer limit.
const policyFile = path.join(__dirname, '..', 'review-policy-paths');
const begin = '    # BEGIN GENERATED TEAM REVIEWS';
const end = '    # END GENERATED TEAM REVIEWS';

// Only reject roots that are provably different. A glob such as **/pom.xml
// or a bare filename can match in any directory. Leave matching to Git.
function literalRoot(pattern) {
  return /^\/?([A-Za-z0-9._-]+)\/./.exec(pattern)?.[1];
}

function hasPossibleInclusion(patterns, exclusion) {
  const root = literalRoot(exclusion);
  return patterns.some(pattern => {
    if (pattern.startsWith('!')) return false;
    const includedRoot = literalRoot(pattern);
    return !root || !includedRoot || includedRoot === root;
  });
}

// A group is one ordered gitignore list. Splitting it at an arbitrary line could
// detach a negation from the patterns it excludes.
function parseGroups(source) {
  const groups = [];
  const inclusions = new Set();
  let group;
  for (const line of source.split(/\r?\n/)) {
    if (!line.trim()) continue;
    if (line.startsWith('# [')) {
      const match = /^# \[([A-Za-z0-9][A-Za-z0-9._-]*(?: [A-Za-z0-9._-]+)*)\]$/.exec(line);
      if (!match) throw new Error(`Invalid review group header: ${line}`);
      const name = match[1];
      if (groups.some(entry => entry.name === name)) throw new Error(`Duplicate review group: ${name}`);
      group = { name, patterns: [] };
      groups.push(group);
      continue;
    }
    if (line.startsWith('#')) continue;
    if (!group) throw new Error(`Pattern outside a review group: ${line}`);
    if (line !== line.trim()) throw new Error(`Unexpected whitespace in pattern: ${line}`);
    // Inclusions stay unique across the policy. Each ruleset needs its own exclusions.
    const isExclusion = line.startsWith('!');
    if (isExclusion ? group.patterns.includes(line) : inclusions.has(line)) {
      throw new Error(`Duplicate review pattern: ${line}`);
    }
    if (isExclusion) {
      if (line === '!') throw new Error(`Empty exclusion in ${group.name}`);
      if (!hasPossibleInclusion(group.patterns, line.slice(1))) {
        throw new Error(`${group.name}: keep ${line} after its inclusion in the same group`);
      }
    } else {
      inclusions.add(line);
    }
    group.patterns.push(line);
    if (group.patterns.length > maxPatterns) {
      throw new Error(`${group.name} exceeds ${maxPatterns} patterns. Split it into smaller review groups.`);
    }
  }
  if (!groups.length) throw new Error('No review groups defined');
  for (const { name, patterns } of groups) {
    if (!patterns.length) throw new Error(`Empty review group: ${name}`);
  }
  return groups;
}

function readGroups() {
  return parseGroups(readFileSync(policyFile, 'utf8'));
}

// Keep the queue fallback out of these rulesets. Only apache/root can bypass
// the team requirement. The repository-wide approval still comes from Merge Queue.
function renderGroup({ name, patterns }) {
  return `    - name: Review - ${name}
      target: branch
      enforcement: active
      bypass_actors: [{actor_id: 118420, actor_type: Team, bypass_mode: always}]
      conditions: {ref_name: {include: [refs/heads/${branch}], exclude: []}}
      rules:
        - type: pull_request
          parameters:
            allowed_merge_methods: [squash]
            dismiss_stale_reviews_on_push: true
            require_code_owner_review: false
            require_extra_approval_for_unattributed_changes: false
            require_last_push_approval: false
            required_approving_review_count: 0
            required_review_thread_resolution: false
            required_reviewers:
              - reviewer: {id: ${committerTeamId}, type: Team}
                minimum_approvals: ${minimumApprovals}
                file_patterns:
${patterns.map(pattern => `                  - ${JSON.stringify(pattern)}`).join('\n')}`;
}

// Replace only the marked region so hand-written ASF settings keep their formatting.
function renderConfiguration(configuration, groups) {
  const eol = configuration.includes('\r\n') ? '\r\n' : '\n';
  const lines = configuration.split(eol);
  const start = lines.indexOf(begin);
  const stop = lines.indexOf(end);
  if (start < 0 || stop <= start || start !== lines.lastIndexOf(begin) || stop !== lines.lastIndexOf(end)) {
    throw new Error('Expected exactly one ordered pair of generated team review markers in .asf.yaml');
  }
  const generated = groups.map(renderGroup).join('\n').replaceAll('\n', eol);
  lines.splice(start + 1, stop - start - 1,
    '    # Edit .github/review-policy-paths and run node .github/scripts/review-policy-config.cjs --write',
    '    # All groups require apache/seatunnel-committers. Only apache/root can bypass these rules.',
    generated);
  return lines.join(eol);
}

if (require.main === module) {
  const mode = process.argv[2];
  if (process.argv.length !== 3 || !['--write', '--check'].includes(mode)) {
    throw new Error('Usage: node .github/scripts/review-policy-config.cjs --write|--check');
  }
  const file = path.join(__dirname, '..', '..', '.asf.yaml');
  const current = readFileSync(file, 'utf8');
  const updated = renderConfiguration(current, readGroups());
  if (current !== updated) {
    if (mode === '--check') throw new Error('Run node .github/scripts/review-policy-config.cjs --write');
    writeFileSync(file, updated);
  }
}

module.exports = { branch, committerTeamId, minimumApprovals, parseGroups, readGroups, renderConfiguration };
