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
  createTime: 'Create Time',
  duration: 'Duration',
  notFound: {
    title: 'Job not found',
    description:
      'Job {jobId} is unknown to this cluster, or it has expired from the finished-job history.'
  },
  loadError: {
    title: 'Could not load job',
    description: 'Could not load job {jobId}: {error}',
    refresh: 'Could not refresh job {jobId}: {error}. Retrying.'
  },
  tabs: {
    overview: 'Overview',
    exception: 'Exception',
    configuration: 'Configuration',
    checkpoints: 'Checkpoints',
    log: 'Log'
  },
  table: {
    name: 'Name',
    receivedBytes: 'Received Bytes',
    writeBytes: 'Write Bytes',
    receivedCount: 'Received Count',
    writeCount: 'Write Count',
    receivedQps: 'Received QPS',
    writeQps: 'Write QPS',
    receivedBytesPerSecond: 'Received Bytes PerSecond',
    writeBytesPerSecond: 'Write Bytes PerSecond'
  },
  observability: {
    time: 'Time',
    // Source
    sourceReadRatio: 'Source Read Ratio',
    sourceIdleRatio: 'Source Idle Ratio',
    // Transform
    transformBusyRatio: 'Transform Busy Ratio',
    processMsPerRecord: 'Process (ms/record)',
    recordsIn: 'Records In',
    recordsOut: 'Records Out',
    // Sink
    sinkBusyRatio: 'Sink Busy Ratio',
    writeMsPerRecord: 'Write (ms/record)',
    // Edge
    bpRatio: 'Downstream Wait Ratio',
    queueFillRatio: 'Queue Fill Ratio'
  },
  checkpoints: {
    refresh: 'Refresh',
    noSnapshot: 'No checkpoint snapshot',
    updatedAt: 'Updated at {time}',
    loadFailed: 'Failed to load checkpoint data.',
    pipeline: 'Pipeline',
    triggered: 'Triggered',
    completed: 'Completed',
    failed: 'Failed',
    inProgress: 'In Progress',
    restored: 'Restored',
    latestCompleted: 'Latest Completed',
    latestSavepoint: 'Latest Savepoint',
    checkpoint: 'Checkpoint',
    status: 'Status',
    duration: 'Duration (ms)',
    stateSize: 'State Size',
    failureReason: 'Failure Reason',
    action: 'Action',
    restoreLatest: 'Restore Latest State',
    restoreFromCheckpoint: 'Restore From Checkpoint',
    restoreFromSavepoint: 'Restore From Savepoint',
    stopBeforeRestore: 'Stop, savepoint-stop, or cancel this job before restoring its state.'
  },
  liveMetrics: {
    pinnedTitle: 'Pinned live metrics',
    pinnedHint: 'Session · max {limit} · shared Overview poll',
    emptyPinned: 'Pin a metric from the vertex/edge drawer to keep watching here.',
    pin: 'Pin',
    unpin: 'Unpin',
    pinLimit: 'Pin limit reached ({limit}). Unpin one first.',
    chartEmpty: 'No series in the current window',
    unitRatio: 'Ratio',
    unitDuration: 'Duration (ms/record)',
    unitCount: 'Records',
    unitDelay: 'Source Delay (s · session)',
    unitOffsets: 'Source Offset Lag (offsets · session)'
  },
  sourceLag: {
    sectionTitle: 'Source Lag (Latest Snapshot)',
    sectionHint: 'Select a source to focus its downstream path · Units stay separate',
    showAllPaths: 'Show all paths',
    liveSnapshot: 'Live · 2s',
    metricEventToEmit: 'Event-to-emit delay',
    metricEventToFetch: 'Event-to-fetch delay',
    metricOffsetLag: 'Partition offset lag',
    fresh: 'Fresh',
    stale: 'Stale',
    unavailable: 'Unavailable',
    measuredZero: 'Measured 0',
    unsupported: 'Unsupported',
    sampledAt: 'Sampled {time}',
    sessionTrend: 'Session Δ',
    waitingTrend: 'Collecting session trend…',
    pinPathMetrics: 'Pin path metrics',
    inspectDetails: 'Inspect details',
    sharedPressure: 'Shared vertex',
    drawerSectionTitle: 'Source Lag Snapshot',
    diagnosis: {
      downstreamBottleneck: 'Likely downstream bottleneck',
      sharedBottleneck: 'Shared downstream bottleneck',
      sourceFetchLag: 'Likely source fetch lag',
      undetermined: 'Cause undetermined',
      healthy: 'Lag within target',
      staleOrMissing: 'Telemetry stale or unavailable',
      downstreamSummary:
        '{vertex} shows high downstream pressure (wait {wait}, queue fill {fill}, busy {busy}).',
      sharedSummary:
        'Shared vertex {vertex} shows aggregate pressure (wait {wait}, queue fill {fill}, busy {busy}); pressure is shared across multiple inputs.',
      sourceFetchSummary:
        'Event was already {fetchLag} old at fetch time while downstream pressure is low (wait {wait}, queue fill {fill}). Downstream sink is unmarked.',
      undeterminedPressureMissing:
        'Lag is {lag}, but downstream pressure telemetry is missing or stale. Cause remains undetermined.',
      undeterminedNoFetch:
        'Lag is {lag} with low downstream pressure (wait {wait}, queue fill {fill}), and no fresh event-to-fetch measurement is available. Cause remains undetermined.',
      healthySummary:
        'Source lag is measured at {lag}; focused downstream path has no backpressure.',
      staleSummary:
        'Latest lag sample is stale or unavailable (shown as — rather than 0). Bottleneck attribution is paused until fresh telemetry arrives.'
    }
  }
}
