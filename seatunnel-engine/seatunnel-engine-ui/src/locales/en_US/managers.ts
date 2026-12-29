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
