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
  diagnostics: 'Diagnostics',
  snapshot: {
    title: 'Live Metrics',
    refresh: 'Refresh metrics',
    lastRefresh: 'Last refreshed: {time}',
    partial: 'Unavailable: {sources}',
    cluster: 'Job counts',
    resources: 'Worker resources',
    nodes: 'Node metrics',
    reporting: 'Nodes reporting',
    master: 'Active master',
    running: 'Running jobs',
    pending: 'Pending jobs',
    fixedSlots: 'Fixed slots used / capacity',
    dynamicSlots: 'Dynamic slots in use',
    maxHeap: 'Highest reported heap usage',
    maxPending: 'Most pending calls on one node',
    address: 'Node',
    status: 'Metrics status',
    reported: 'Reported',
    timeout: 'Timed out',
    unavailable: 'Unavailable',
    heap: 'Heap used / max',
    cpu: 'Process CPU',
    slots: 'Slots',
    dynamic: '{count} in use (dynamic)',
    pendingCalls: 'Pending calls',
    operationQueue: 'Hazelcast operation queue',
    threads: 'JVM threads'
  },
  optionRules: {
    title: 'Connector Option Rules',
    pluginType: 'Plugin Type',
    pluginName: 'Plugin Name',
    pluginNamePlaceholder: 'FakeSource, Console, Filter, ...',
    load: 'Load',
    pluginRequired: 'Plugin name is required.',
    loadFailed: 'Failed to load connector option rules.',
    required: 'Required',
    optional: 'Optional',
    root: 'Root',
    conditional: 'Conditional',
    conditionRules: 'Condition Rules',
    valueConstraints: 'Value Constraints',
    section: 'Section',
    ruleType: 'Rule Type',
    expression: 'Expression',
    expressionTree: 'Expression Tree',
    requiredCount: 'Required Options',
    optionalCount: 'Optional Options',
    conditionCount: 'Nested Conditions',
    condition: 'Condition',
    key: 'Key',
    type: 'Type',
    defaultValue: 'Default',
    fallbackKeys: 'Fallback Keys',
    optionValues: 'Allowed Values',
    description: 'Description'
  },
  httpStatus: {
    title: 'HTTP Service Status',
    refresh: 'Refresh',
    loadFailed: 'Failed to load HTTP service status.',
    enabled: 'Enabled',
    disabled: 'Disabled',
    http: 'HTTP',
    https: 'HTTPS',
    httpPort: 'HTTP Port',
    httpsPort: 'HTTPS Port',
    contextPath: 'Context Path',
    dynamicPort: 'Dynamic Port',
    basicAuth: 'Basic Auth',
    mutualTls: 'Mutual TLS'
  }
}
