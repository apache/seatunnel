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
  id: 'ID',
  createTime: '开始时间',
  duration: '运行时间',
  notFound: {
    title: '作业不存在',
    description: '作业 {jobId} 在当前集群中不存在，或已从已完成作业历史中过期。'
  },
  loadError: {
    title: '加载作业失败',
    description: '无法加载作业 {jobId}：{error}',
    refresh: '刷新作业 {jobId} 失败：{error}，正在重试。'
  },
  tabs: {
    overview: '概览',
    exception: '异常',
    configuration: '配置',
    checkpoints: 'Checkpoint',
    log: '日志'
  },
  table: {
    name: '名称',
    receivedBytes: '读取字节数',
    writeBytes: '写入字节数',
    receivedCount: '读取条数',
    writeCount: '写入条数',
    receivedQps: '读取 QPS',
    writeQps: '写入 QPS',
    receivedBytesPerSecond: '读取字节/秒',
    writeBytesPerSecond: '写入字节/秒'
  },
  observability: {
    time: '时间',
    // Source
    sourceReadRatio: 'Source 读取占比',
    sourceIdleRatio: 'Source 空闲占比',
    // Transform
    transformBusyRatio: 'Transform 忙碌占比',
    processMsPerRecord: '处理耗时（毫秒/条）',
    recordsIn: '输入条数',
    recordsOut: '输出条数',
    // Sink
    sinkBusyRatio: 'Sink 忙碌占比',
    writeMsPerRecord: '写入耗时（毫秒/条）',
    // Edge
    bpRatio: '下游等待占比',
    queueFillRatio: '队列填充率'
  },
  checkpoints: {
    refresh: '刷新',
    noSnapshot: '暂无 Checkpoint 快照',
    updatedAt: '更新时间 {time}',
    loadFailed: '加载 Checkpoint 数据失败。',
    pipeline: 'Pipeline',
    triggered: '触发次数',
    completed: '完成次数',
    failed: '失败次数',
    inProgress: '进行中',
    restored: '恢复次数',
    latestCompleted: '最近完成',
    latestSavepoint: '最近保存点',
    checkpoint: 'Checkpoint',
    status: '状态',
    duration: '耗时（毫秒）',
    stateSize: '状态大小',
    failureReason: '失败原因',
    action: '操作',
    restoreLatest: '恢复最新状态',
    restoreFromCheckpoint: '从 Checkpoint 恢复',
    restoreFromSavepoint: '从 Savepoint 恢复',
    stopBeforeRestore: '请先停止、保存点停止或取消此作业，再恢复其状态。'
  },
  liveMetrics: {
    pinnedTitle: '已固定实时指标',
    pinnedHint: '会话级 · 最多 {limit} 条 · 复用 Overview 轮询',
    emptyPinned: '在节点/边抽屉中 Pin 指标后，可在此持续观察。',
    pin: '固定',
    unpin: '取消固定',
    pinLimit: '已达 Pin 上限（{limit}），请先取消一条。',
    chartEmpty: '当前窗口暂无时序数据',
    unitRatio: '占比',
    unitDuration: '耗时（毫秒/条）',
    unitCount: '条数',
    unitDelay: 'Source 延迟（秒 · 会话采样）',
    unitOffsets: 'Source 位点积压（offsets · 会话采样）'
  },
  sourceLag: {
    sectionTitle: 'Source 延迟（最新快照）',
    sectionHint: '点击 Source 聚焦其下游链路 · 不同单位独立展示',
    showAllPaths: '显示全部链路',
    liveSnapshot: '实时 · 2s',
    metricEventToEmit: '事件发出延迟 (Event-to-emit)',
    metricEventToFetch: '事件抓取延迟 (Event-to-fetch)',
    metricOffsetLag: '分区位点积压 (Offset lag)',
    fresh: '新鲜',
    stale: '过期',
    unavailable: '不可用',
    measuredZero: '实测为 0',
    unsupported: '不支持',
    sampledAt: '采样 {time}',
    sessionTrend: '会话变化',
    waitingTrend: '累计会话趋势中…',
    pinPathMetrics: '固定链路指标',
    inspectDetails: '查看详情',
    sharedPressure: '共享节点',
    drawerSectionTitle: 'Source 延迟快照',
    diagnosis: {
      downstreamBottleneck: '疑似下游瓶颈',
      sharedBottleneck: '共享下游瓶颈',
      sourceFetchLag: '疑似源端抓取滞后',
      undetermined: '原因待定',
      healthy: '延迟正常',
      staleOrMissing: '采样过期或缺失',
      downstreamSummary: '{vertex} 下游压力偏高（等待 {wait}，队列填充 {fill}，忙碌 {busy}）。',
      sharedSummary:
        '共享节点 {vertex} 存在聚合压力（等待 {wait}，队列填充 {fill}，忙碌 {busy}），压力由多路输入共享，不归因给单一源。',
      sourceFetchSummary:
        '事件抓取时已落后 {fetchLag}，且下游压力很低（等待 {wait}，队列填充 {fill}），不将下游 Sink 标为瓶颈。',
      undeterminedPressureMissing:
        '当前延迟 {lag}，但下游压力采样缺失或已过期，暂无法判定瓶颈原因。',
      undeterminedNoFetch:
        '当前延迟 {lag} 且下游压力较低（等待 {wait}，队列填充 {fill}），但缺少新鲜的抓取延迟测量，暂不归因。',
      healthySummary: '当前实测延迟 {lag}，所选下游链路无反压拥堵。',
      staleSummary: '最新延迟采样已过期或不可用（显示为 — 而非 0），待采样恢复后再判定瓶颈。'
    }
  }
}
