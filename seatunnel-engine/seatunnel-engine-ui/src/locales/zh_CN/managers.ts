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
  managers: '监控',
  nodes: '节点列表',
  allNodes: '全部',
  worker: '工作节点',
  master: '当前主节点',
  unknownRole: '角色未知',
  role: '角色',
  search: '搜索节点地址或标签',
  reporting: '上报节点数',
  mostHeap: '最高堆内存使用率',
  mostPending: '单节点最大待处理调用数',
  pending: '待处理调用',
  queue: 'Hazelcast 操作队列',
  sample: '采集状态',
  reported: '已上报',
  timeout: '采集超时',
  unavailable: '不可用',
  lastRefresh: '最近刷新',
  autoRefresh: '每 30 秒自动刷新',
  address: '地址',
  cpu: '进程 CPU',
  heap: '堆内存使用率',
  heapBytes: '堆内存已用 / 上限',
  physical: '物理内存',
  gc: 'GC 次数（Minor / Major）',
  threads: '线程数',
  slots: '槽位',
  details: '详情',
  refresh: '刷新',
  monitor_unavailable: '系统监控暂不可用，已清除之前的数值。',
  resource_unavailable: 'Worker 资源暂不可用，并不代表集群没有 Worker。',
  viewReportingNodes: '查看全部上报节点',
  reportedOnly: '仅已上报节点',
  clearReportedOnly: '显示全部节点',
  snapshot_hint:
    '系统监控与 Worker 资源为独立快照。资源值来自最近一次心跳；响应时间不表示心跳新鲜度。',
  collected_at: '资源响应时间',
  dynamic_used: '动态 — 已用 {used}（无固定容量）',
  fixed_slots: '已用 {used} / {total}，空闲 {free}',
  cpu_resources: 'CPU 核心（可用 / 总计）',
  heap_resources: '堆内存资源（可用 / 总计）',
  cpu_usage: '心跳 CPU 使用率',
  memory_usage: '心跳内存使用率',
  running_jobs: '运行中作业数',
  tags: '标签',
  resources: 'Worker 资源',
  monitoring: '系统监控',
  rawMetrics: '原始指标',
  monitor_missing: '该节点暂无系统监控采样。',
  tagEditor: {
    title: 'Worker Tags',
    content: 'Tags',
    placeholder: '每行一个 tag，例如：zone=prod',
    update: '更新 Tags',
    clear: '清空 Tags',
    success: '节点 Tags 已更新。',
    failed: '更新节点 Tags 失败。',
    outcomeUnknown: '无法确认 Tags 是否已更新，请刷新后再重试。',
    invalid: '每行 tag 必须使用 key=value 格式。',
    contentRequired: '请至少填写一个 Tag，或使用清空 Tags。',
    duplicate: 'Tag 键不能重复。',
    unrepresentable:
      '该 Worker 的部分 Tags 无法用无歧义的 key=value 行表示（包含换行，或两个 Tag 显示相同）。为避免丢失 Tag，已禁用更新；如需整体替换请使用清空 Tags。',
    local: '当前节点',
    remote: '远端节点',
    remoteHint: '请打开目标节点自己的 Web UI 更新该 Worker。',
    select: '编辑标签',
    workerRequired: '请先选择一个 Worker。',
    confirm: '确认',
    cancelConfirm: '关闭',
    updateConfirmMessage: '确认整体替换该 Worker 的 Tags？选择节点后其他人所做的修改会被覆盖。',
    clearConfirmMessage: '确认清空该 Worker 的全部 Tags？'
  }
}
