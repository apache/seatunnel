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

export default {
  hazelcast: {
    members: 'Members and partitions',
    stores: 'IMap state stores',
    executors: 'Executors',
    source: 'Metric sources',
    sourceText:
      'Members are the serving node’s current membership view. Isolated members outside this view cannot be detected. Samples are cached per member for 30 seconds. Only the master probes cluster safety. Local safety is not a substitute for that probe.',
    eventText:
      'Event times and counts are observations by the current master process, not cluster history. A change between two observations does not measure downtime. Coordinator activation is reported separately.',
    mapText:
      'Local IMap statistics only. Backups are counted separately. Heap cost is an estimate. Counts can fluctuate during migration.',
    executorText:
      'Only distinct samples of the same address, UUID and executor are compared. A queue with no progress needs investigation, not necessarily a stalled thread.',
    loadError: 'Hazelcast monitoring is unavailable. Refresh to retry.',
    coverage: 'Valid samples',
    partial:
      'Some samples are missing or expired. A missing sample does not imply departure. Totals cover sampled members only.',
    split:
      'Members report different masters. Compare their sample times. No cluster total is shown; this alone does not prove a network partition.',
    noMaster: 'No confirmed master sample. Cluster safety and migration are unknown.',
    choose: 'Select a member to inspect local values.',
    master: 'Hazelcast master',
    count: 'Members',
    partitions: 'Partitions',
    safe: 'Safe',
    unsafe: 'Unsafe',
    unknown: 'Unknown',
    yes: 'Yes',
    no: 'No',
    clusterSafe: 'Cluster partition safety',
    localSafe: 'Local partition safety',
    localUnsafe: 'Locally unsafe',
    migrating: 'Migration in progress',
    coordinator: 'Zeta coordinator active',
    masterChanges: 'Master changes',
    joins: 'Joins',
    leaves: 'Departures',
    events: 'Current master observations',
    views: 'Member views',
    sampledAt: 'Sample time',
    reportedMaster: 'Reported master',
    uuid: 'Member UUID',
    previous: 'Previous sample',
    current: 'Current sample',
    expired: 'Expired or invalid time',
    replaced: 'Member replaced',
    store: 'IMap name',
    owned: 'Owned entries',
    backup: 'Backup entries',
    heap: 'Estimated heap (MiB)',
    subtotal: 'Sampled subtotal',
    search: 'Search IMap names',
    executor: 'Executor',
    queue: 'Queued',
    remaining: 'Remaining capacity',
    pool: 'Pool size / maximum',
    delta: 'Executed delta',
    elapsed: 'Interval (s)',
    executed: 'Executed total',
    review: 'Queued without progress',
    shutdown: 'Shut down',
    terminated: 'Terminated',
    attention: 'Only queues and anomalies',
    status: 'Status',
    running: 'No queue',
    all: 'All members',
    unbounded: 'Unbounded',
    noData: 'No valid samples',
    observed: 'Observed by',
    latest: 'Latest sample'
  },
  managers: 'Monitoring',
  nodes: 'Nodes',
  allNodes: 'All',
  worker: 'Worker',
  master: 'Active master',
  unknownRole: 'Unknown role',
  role: 'Role',
  search: 'Search node address or tags',
  reporting: 'Nodes reporting',
  mostHeap: 'Highest reported heap usage',
  mostPending: 'Most pending calls on one node',
  pending: 'Pending calls',
  queue: 'Hazelcast operation queue',
  sample: 'Metrics status',
  reported: 'Reported',
  timeout: 'Timed out',
  unavailable: 'Unavailable',
  lastRefresh: 'Last refreshed',
  autoRefresh: 'Auto-refresh every 30 seconds',
  address: 'Address',
  cpu: 'Process CPU',
  heap: 'Heap usage',
  heapBytes: 'Heap used / max',
  physical: 'Physical memory',
  gc: 'GC count (minor / major)',
  threads: 'Threads',
  slots: 'Slots',
  details: 'Details',
  refresh: 'Refresh',
  monitor_unavailable: 'System monitoring is unavailable. Previous values have been cleared.',
  resource_unavailable:
    'Worker resources are unavailable. This does not mean the cluster has no workers.',
  viewReportingNodes: 'View all reporting nodes',
  reportedOnly: 'Reporting nodes only',
  clearReportedOnly: 'Show all nodes',
  snapshot_hint:
    'Monitoring and worker resources are independent snapshots. Resource values come from the latest heartbeat; response time is not heartbeat freshness.',
  collected_at: 'Resource response time',
  dynamic_used: 'Dynamic — {used} used (no fixed capacity)',
  fixed_slots: '{used} / {total} used, {free} free',
  cpu_resources: 'CPU cores (available / total)',
  heap_resources: 'Heap resources (available / total)',
  cpu_usage: 'Heartbeat CPU usage',
  memory_usage: 'Heartbeat memory usage',
  running_jobs: 'Running job count',
  tags: 'Tags',
  resources: 'Worker resources',
  monitoring: 'System monitoring',
  rawMetrics: 'Raw metrics',
  monitor_missing: 'No system monitoring sample is available for this node.',
  tagEditor: {
    title: 'Worker Tags',
    content: 'Tags',
    placeholder: 'One tag per line, for example: zone=prod',
    update: 'Update Tags',
    clear: 'Clear Tags',
    success: 'Node tags updated.',
    failed: 'Failed to update node tags.',
    outcomeUnknown: 'The tag update result is unknown. Refresh before retrying.',
    invalid: 'Each tag line must use key=value.',
    contentRequired: 'Enter at least one tag, or use Clear Tags.',
    duplicate: 'Tag keys must be unique.',
    unrepresentable:
      'This worker has tags that cannot be shown as unambiguous key=value lines (a line break, or two tags that read the same). Updating is disabled so no tag is lost; use Clear Tags to replace them all.',
    local: 'Current connection',
    select: 'Edit Tags',
    workerRequired: 'Please select a worker first.',
    confirm: 'Confirm',
    cancelConfirm: 'Dismiss',
    updateConfirmMessage:
      'Replace all tags for this worker? Changes made since you selected it will be overwritten.',
    clearConfirmMessage: 'Clear all tags for this worker?'
  }
}
