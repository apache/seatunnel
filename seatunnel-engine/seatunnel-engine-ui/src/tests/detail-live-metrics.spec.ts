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

import { describe, expect, test } from 'vitest'
import {
  buildSeriesFromVertexPoints,
  decodeTargetVertexId,
  resolvePinnedSeries,
  shortOperatorLabel,
  vertexPinFields,
  vertexSeriesId
} from '@/views/jobs/detail-live-metrics'
import {
  formatMetricValue,
  groupSeriesByUnit,
  inferMetricUnit
} from '@/components/live-metrics-chart/group'
import {
  describeRealtimeFetchError,
  effectiveRealtimeWindowMs,
  REALTIME_WINDOW_MS_DEFAULT,
  REALTIME_WINDOW_MS_MAX
} from '@/service/realtime-metrics'
import type {
  RealtimeEdgePoint,
  RealtimeVertexPoint,
  RealtimeVerticesResponse
} from '@/service/realtime-metrics'
import type { Job } from '@/service/job/types'
import {
  appendSessionLagSamples,
  computeDownstreamPath,
  computeSessionLagTrend,
  diagnoseSourceLagPath,
  extractSourceLagReadings
} from '@/views/jobs/detail-source-lag'

describe('detail live metrics helpers', () => {
  test('decodes negative queue ids to target vertex ids', () => {
    expect(decodeTargetVertexId(7)).toBe(7)
    expect(decodeTargetVertexId(-2)).toBe(1)
    expect(decodeTargetVertexId(-10)).toBe(5)
  })

  test('builds a vertex series sorted by ts and mapped to ms', () => {
    const field = vertexPinFields('transform').find(
      (item) => item.field === 'transformProcessNsPerRecord'
    )
    expect(field).toBeDefined()
    expect(field?.unit).toBe('duration')
    const series = buildSeriesFromVertexPoints(
      12,
      'Transform[0]',
      field!,
      [
        { ts: 2000, transformProcessNsPerRecord: 4_000_000 } as RealtimeVertexPoint,
        { ts: 1000, transformProcessNsPerRecord: 2_000_000 } as RealtimeVertexPoint
      ],
      10
    )
    expect(series.id).toBe(vertexSeriesId(12, 'transformProcessNsPerRecord'))
    expect(series.points).toEqual([
      { ts: 1000, value: 2 },
      { ts: 2000, value: 4 }
    ])
  })

  test('resolves pinned vertex series from the shared realtime response', () => {
    const vertices: RealtimeVerticesResponse = {
      bucketMs: 5000,
      fromMs: 0,
      toMs: 5000,
      vertices: [
        {
          vertexId: 1,
          points: [{ ts: 1000, sourceReadRatio: 0.4 } as RealtimeVertexPoint]
        }
      ]
    }
    const series = resolvePinnedSeries(
      [
        {
          id: 'vertex:1:sourceReadRatio',
          name: 'Source[0] · Source Read Ratio',
          kind: 'vertex',
          targetId: 1,
          field: 'sourceReadRatio'
        }
      ],
      vertices,
      undefined,
      { 1: 'Source[0]' },
      10
    )
    expect(series).toHaveLength(1)
    expect(series[0].name).toBe('Source[0] · Source Read Ratio')
    expect(series[0].unit).toBe('ratio')
    expect(series[0].points).toEqual([{ ts: 1000, value: 0.4 }])
  })
})

describe('metric display grouping', () => {
  test('shortens vertex names to operator identifiers', () => {
    expect(shortOperatorLabel('pipeline-1 [Source[0]-FakeSource]')).toBe('Source[0]')
    expect(shortOperatorLabel('plain-name')).toBe('plain-name')
  })

  test('splits mixed units so ratios are not flattened by counts', () => {
    expect(inferMetricUnit('sourceReadRatio')).toBe('ratio')
    expect(inferMetricUnit('sinkWriteNsPerRecord')).toBe('duration')
    expect(inferMetricUnit('sinkRecordsIn')).toBe('count')
    const groups = groupSeriesByUnit([
      { id: 'a', name: 'read', unit: 'ratio', points: [{ ts: 1, value: 0.4 }] },
      { id: 'b', name: 'in', unit: 'count', points: [{ ts: 1, value: 80 }] }
    ])
    expect(groups.map((g) => g.unit)).toEqual(['ratio', 'count'])
    expect(formatMetricValue('ratio', 0.452)).toBe('45.2%')
    expect(formatMetricValue('duration', 1.888)).toBe('1.89 ms')
  })
})

describe('shared realtime fetch helpers', () => {
  test('caps the query window at 10 minutes', () => {
    expect(effectiveRealtimeWindowMs()).toBe(REALTIME_WINDOW_MS_DEFAULT)
    expect(effectiveRealtimeWindowMs(20 * 60 * 1000)).toBe(REALTIME_WINDOW_MS_MAX)
  })

  test('maps fetch errors without leaking response bodies', () => {
    expect(describeRealtimeFetchError({ response: { status: 503 } })).toBe(
      'Realtime metrics disabled on master'
    )
    expect(describeRealtimeFetchError({ response: { status: 404 } })).toBe(
      'Realtime metrics job not found'
    )
    expect(describeRealtimeFetchError(new Error('network'))).toBe(
      'Failed to fetch realtime metrics'
    )
  })
})

describe('source lag extraction and path diagnosis (#14317)', () => {
  const NOW = 1_735_281_120_000

  const singleSourceJob = (overrides: Partial<Job> = {}): Job =>
    ({
      jobId: '14317',
      jobName: 'live_order_sync',
      jobStatus: 'RUNNING',
      errorMsg: '',
      createTime: '2026-12-27 11:00:00',
      finishTime: '',
      jobDag: {
        jobId: '14317',
        pipelineEdges: {
          '1': [
            { inputVertexId: '1', targetVertexId: '2' },
            { inputVertexId: '2', targetVertexId: '3' }
          ]
        },
        vertexInfoMap: [
          {
            vertexId: 1,
            type: 'source',
            vertexName: 'pipeline-1 [Source[0]-MySQL-CDC]',
            tablePaths: ['shop.orders']
          },
          {
            vertexId: 2,
            type: 'transform',
            vertexName: 'pipeline-1 [Transform[0]-SQL]',
            tablePaths: ['shop.orders']
          },
          {
            vertexId: 3,
            type: 'sink',
            vertexName: 'pipeline-1 [Sink[0]-Jdbc]',
            tablePaths: ['warehouse.orders']
          }
        ]
      },
      metrics: {
        CDCRecordEmitDelayPerVertex: { 'Source[0]': '128000' },
        CDCRecordEmitDelayTimestampPerVertex: { 'Source[0]': String(NOW - 2000) }
      },
      pluginJarsUrls: [],
      ...overrides
    }) as unknown as Job

  test('regression: identical 128s emit lag distinguishes slow sink, fresh fetch lag, unsupported fetch, and missing/stale pressure', () => {
    // 1) Slow JDBC writes: high wait (87%), full queue (96%), busy sink (98%)
    const sinkJob = singleSourceJob({
      metrics: {
        CDCRecordEmitDelayPerVertex: { 'Source[0]': '128000' },
        CDCRecordEmitDelayTimestampPerVertex: { 'Source[0]': String(NOW - 2000) },
        CDCRecordFetchDelayPerVertex: { 'Source[0]': '4000' },
        CDCRecordFetchDelayTimestampPerVertex: { 'Source[0]': String(NOW - 2000) }
      } as unknown as Job['metrics']
    })
    const [sinkLag] = extractSourceLagReadings(sinkJob, NOW)
    const path = computeDownstreamPath(sinkJob.jobDag, 1)
    const sinkDiag = diagnoseSourceLagPath(
      sinkLag,
      path,
      sinkJob.jobDag.vertexInfoMap,
      {
        1: { ts: NOW - 2000, sourceReadRatio: 0.17 } as RealtimeVertexPoint,
        2: { ts: NOW - 2000, transformBusyRatio: 0.24 } as RealtimeVertexPoint,
        3: { ts: NOW - 2000, sinkBusyRatio: 0.98 } as RealtimeVertexPoint
      },
      {
        2: {
          ts: NOW - 2000,
          bpRatio: 0.02,
          queueFillRatio: 0.12,
          queueSize: 120,
          queueCapacity: 1000
        } as RealtimeEdgePoint,
        3: {
          ts: NOW - 2000,
          bpRatio: 0.87,
          queueFillRatio: 0.96,
          queueSize: 1920,
          queueCapacity: 2000
        } as RealtimeEdgePoint
      },
      NOW
    )
    expect(sinkDiag.kind).toBe('downstream_bottleneck')
    expect(sinkDiag.bottleneckVertexId).toBe(3)
    expect(sinkDiag.isSharedBottleneck).toBe(false)

    // 2) Same 128s emit lag + fresh 125s event-to-fetch + low downstream pressure -> source_fetch_lag
    const fetchJob = singleSourceJob({
      metrics: {
        CDCRecordEmitDelayPerVertex: { 'Source[0]': '128000' },
        CDCRecordEmitDelayTimestampPerVertex: { 'Source[0]': String(NOW - 2000) },
        CDCRecordFetchDelayPerVertex: { 'Source[0]': '125000' },
        CDCRecordFetchDelayTimestampPerVertex: { 'Source[0]': String(NOW - 2000) }
      } as unknown as Job['metrics']
    })
    const [fetchLag] = extractSourceLagReadings(fetchJob, NOW)
    const lowPressureEdges: Record<number, RealtimeEdgePoint> = {
      2: {
        ts: NOW - 2000,
        bpRatio: 0.01,
        queueFillRatio: 0.06,
        queueSize: 60,
        queueCapacity: 1000
      } as RealtimeEdgePoint,
      3: {
        ts: NOW - 2000,
        bpRatio: 0.02,
        queueFillRatio: 0.08,
        queueSize: 160,
        queueCapacity: 2000
      } as RealtimeEdgePoint
    }
    const lowPressureVertices: Record<number, RealtimeVertexPoint> = {
      1: { ts: NOW - 2000, sourceReadRatio: 0.93 } as RealtimeVertexPoint,
      2: { ts: NOW - 2000, transformBusyRatio: 0.11 } as RealtimeVertexPoint,
      3: { ts: NOW - 2000, sinkBusyRatio: 0.19 } as RealtimeVertexPoint
    }
    const fetchDiag = diagnoseSourceLagPath(
      fetchLag,
      path,
      fetchJob.jobDag.vertexInfoMap,
      lowPressureVertices,
      lowPressureEdges,
      NOW
    )
    expect(fetchDiag.kind).toBe('source_fetch_lag')
    expect(fetchDiag.bottleneckVertexId).toBe(1)

    // 3) Same 128s emit lag ONLY (event-to-fetch unsupported) + low downstream pressure -> undetermined
    const emitOnlyJob = singleSourceJob()
    const [emitOnlyLag] = extractSourceLagReadings(emitOnlyJob, NOW)
    expect(emitOnlyLag.fetchDelaySupported).toBe(false)
    const emitOnlyDiag = diagnoseSourceLagPath(
      emitOnlyLag,
      path,
      emitOnlyJob.jobDag.vertexInfoMap,
      lowPressureVertices,
      lowPressureEdges,
      NOW
    )
    expect(emitOnlyDiag.kind).toBe('undetermined')
    expect(emitOnlyDiag.bottleneckVertexId).toBeNull()
    expect(emitOnlyDiag.pressureMissingOrStale).toBe(false)

    // 4) Same 128s emit lag + missing pressure samples -> undetermined with pressureMissingOrStale
    const missingPressureDiag = diagnoseSourceLagPath(
      fetchLag,
      path,
      fetchJob.jobDag.vertexInfoMap,
      {},
      {},
      NOW
    )
    expect(missingPressureDiag.kind).toBe('undetermined')
    expect(missingPressureDiag.bottleneckVertexId).toBeNull()
    expect(missingPressureDiag.pressureMissingOrStale).toBe(true)

    // 5) Same 128s emit lag + stale pressure samples (45s old) -> undetermined
    const stalePressureDiag = diagnoseSourceLagPath(
      fetchLag,
      path,
      fetchJob.jobDag.vertexInfoMap,
      lowPressureVertices,
      {
        3: {
          ts: NOW - 45_000,
          bpRatio: 0.9,
          queueFillRatio: 0.98,
          queueSize: 1960,
          queueCapacity: 2000
        } as RealtimeEdgePoint
      },
      NOW
    )
    expect(stalePressureDiag.kind).toBe('undetermined')
    expect(stalePressureDiag.bottleneckVertexId).toBeNull()
    expect(stalePressureDiag.pressureMissingOrStale).toBe(true)

    // 6) Two-subtask stale fetch case: fresh emit lag (128s now) + stale fetch lag (125s from 1m ago)
    //    + low downstream pressure -> diagnosis must stay undetermined (never blame source fetch).
    const staleFetchJob = singleSourceJob({
      metrics: {
        CDCRecordEmitDelayPerVertex: { 'Source[0]': '128000' },
        CDCRecordEmitDelayTimestampPerVertex: { 'Source[0]': String(NOW - 2000) },
        CDCRecordFetchDelayPerVertex: { 'Source[0]': '125000' },
        CDCRecordFetchDelayTimestampPerVertex: { 'Source[0]': String(NOW - 60_000) }
      } as unknown as Job['metrics']
    })
    const [staleFetchLag] = extractSourceLagReadings(staleFetchJob, NOW)
    expect(staleFetchLag.freshness).toBe('fresh')
    expect(staleFetchLag.fetchDelayValue).toBe(125)
    expect(staleFetchLag.fetchDelayFreshness).toBe('stale')
    const staleFetchDiag = diagnoseSourceLagPath(
      staleFetchLag,
      path,
      staleFetchJob.jobDag.vertexInfoMap,
      lowPressureVertices,
      lowPressureEdges,
      NOW
    )
    expect(staleFetchDiag.kind).toBe('undetermined')
    expect(staleFetchDiag.bottleneckVertexId).toBeNull()

    // 7) Fresh emit lag + fetch delay without its own timestamp -> not verifiably fresh -> undetermined
    const untimestampedFetchJob = singleSourceJob({
      metrics: {
        CDCRecordEmitDelayPerVertex: { 'Source[0]': '128000' },
        CDCRecordEmitDelayTimestampPerVertex: { 'Source[0]': String(NOW - 2000) },
        CDCRecordFetchDelayPerVertex: { 'Source[0]': '125000' }
      } as unknown as Job['metrics']
    })
    const [untimestampedFetchLag] = extractSourceLagReadings(untimestampedFetchJob, NOW)
    expect(untimestampedFetchLag.fetchDelaySampleTimeMs).toBeNull()
    expect(untimestampedFetchLag.fetchDelayFreshness).toBe('unavailable')
    const untimestampedFetchDiag = diagnoseSourceLagPath(
      untimestampedFetchLag,
      path,
      untimestampedFetchJob.jobDag.vertexInfoMap,
      lowPressureVertices,
      lowPressureEdges,
      NOW
    )
    expect(untimestampedFetchDiag.kind).toBe('undetermined')
    expect(untimestampedFetchDiag.bottleneckVertexId).toBeNull()

    // 8) Measured zero still displays as fresh 0 s and diagnoses as healthy
    const zeroLagJob = singleSourceJob({
      metrics: {
        CDCRecordEmitDelayPerVertex: { 'Source[0]': '0' },
        CDCRecordEmitDelayTimestampPerVertex: { 'Source[0]': String(NOW - 2000) },
        CDCRecordFetchDelayPerVertex: { 'Source[0]': '0' },
        CDCRecordFetchDelayTimestampPerVertex: { 'Source[0]': String(NOW - 2000) }
      } as unknown as Job['metrics']
    })
    const [zeroLag] = extractSourceLagReadings(zeroLagJob, NOW)
    expect(zeroLag.freshness).toBe('fresh')
    expect(zeroLag.value).toBe(0)
    const zeroDiag = diagnoseSourceLagPath(
      zeroLag,
      path,
      zeroLagJob.jobDag.vertexInfoMap,
      lowPressureVertices,
      lowPressureEdges,
      NOW
    )
    expect(zeroDiag.kind).toBe('healthy')
  })

  test('handles multi-source jobs with mixed units, shared downstream sink, unrelated busy branch, and measured zero vs stale', () => {
    const multiJob = {
      jobId: '14399',
      jobName: 'multi_source_job',
      jobStatus: 'RUNNING',
      errorMsg: '',
      createTime: '2026-12-27 11:00:00',
      finishTime: '',
      jobDag: {
        jobId: '14399',
        pipelineEdges: {
          '1': [
            { inputVertexId: '1', targetVertexId: '4' },
            { inputVertexId: '4', targetVertexId: '6' },
            { inputVertexId: '2', targetVertexId: '5' },
            { inputVertexId: '5', targetVertexId: '6' },
            { inputVertexId: '3', targetVertexId: '7' }
          ]
        },
        vertexInfoMap: [
          {
            vertexId: 1,
            type: 'source',
            vertexName: 'pipeline-1 [Source[0]-MySQL-CDC]',
            tablePaths: ['shop.orders']
          },
          {
            vertexId: 2,
            type: 'source',
            vertexName: 'pipeline-1 [Source[1]-Kafka]',
            tablePaths: ['topic.payments']
          },
          {
            vertexId: 3,
            type: 'source',
            vertexName: 'pipeline-1 [Source[2]-MySQL-CDC]',
            tablePaths: ['shop.audit']
          },
          {
            vertexId: 4,
            type: 'transform',
            vertexName: 'pipeline-1 [Transform[0]-SQL]',
            tablePaths: ['shop.orders']
          },
          {
            vertexId: 5,
            type: 'transform',
            vertexName: 'pipeline-1 [Transform[1]-SQL]',
            tablePaths: ['topic.payments']
          },
          {
            vertexId: 6,
            type: 'sink',
            vertexName: 'pipeline-1 [Sink[0]-Jdbc]',
            tablePaths: ['dwd.orders_pay']
          },
          {
            vertexId: 7,
            type: 'sink',
            vertexName: 'pipeline-1 [Sink[1]-Elasticsearch]',
            tablePaths: ['idx_audit']
          }
        ]
      },
      metrics: {
        CDCRecordEmitDelayPerVertex: { 'Source[0]': '128000', 'Source[2]': '0' },
        CDCRecordEmitDelayTimestampPerVertex: {
          'Source[0]': String(NOW - 2000),
          'Source[2]': String(NOW - 2000)
        },
        SourceOffsetLagPerVertex: { 'Source[1]': '42800' },
        SourceOffsetLagTimestampPerVertex: { 'Source[1]': String(NOW - 2000) }
      },
      pluginJarsUrls: []
    } as unknown as Job

    const readings = extractSourceLagReadings(multiJob, NOW)
    expect(readings).toHaveLength(3)
    expect(readings[0].unit).toBe('s')
    expect(readings[0].value).toBe(128)
    expect(readings[1].unit).toBe('offsets')
    expect(readings[1].value).toBe(42800)
    // Measured 0 is fresh and numerically 0 (distinct from unavailable/stale)
    expect(readings[2].freshness).toBe('fresh')
    expect(readings[2].value).toBe(0)

    const ordersPath = computeDownstreamPath(multiJob.jobDag, 1)
    expect(ordersPath.vertexIds.has(6)).toBe(true)
    expect(ordersPath.vertexIds.has(7)).toBe(false)
    expect(ordersPath.sharedVertexIds.has(6)).toBe(true)

    const sharedDiag = diagnoseSourceLagPath(
      readings[0],
      ordersPath,
      multiJob.jobDag.vertexInfoMap,
      {
        6: { ts: NOW - 2000, sinkBusyRatio: 0.96 } as RealtimeVertexPoint,
        7: { ts: NOW - 2000, sinkBusyRatio: 0.99 } as RealtimeVertexPoint
      },
      {
        6: {
          ts: NOW - 2000,
          bpRatio: 0.84,
          queueFillRatio: 0.95,
          queueSize: 1900,
          queueCapacity: 2000
        } as RealtimeEdgePoint,
        7: {
          ts: NOW - 2000,
          bpRatio: 0.95,
          queueFillRatio: 0.99,
          queueSize: 1980,
          queueCapacity: 2000
        } as RealtimeEdgePoint
      },
      NOW
    )
    expect(sharedDiag.kind).toBe('downstream_bottleneck')
    expect(sharedDiag.bottleneckVertexId).toBe(6)
    expect(sharedDiag.isSharedBottleneck).toBe(true)

    // Session trend and unit grouping stay separate for delay (s) vs offsets vs ratio
    let history = appendSessionLagSamples({}, readings, NOW - 60_000)
    history = appendSessionLagSamples(
      history,
      readings.map((r) => (r.vertexId === 1 ? { ...r, value: 140, sampleTimeMs: NOW } : r)),
      NOW
    )
    expect(computeSessionLagTrend(history[1]).delta).toBe(12)
    expect(computeSessionLagTrend(history[1]).direction).toBe('rising')

    const groups = groupSeriesByUnit([
      { id: 'a', name: 'emit', unit: 'delay', points: [{ ts: NOW, value: 128 }] },
      { id: 'b', name: 'offset', unit: 'offsets', points: [{ ts: NOW, value: 42800 }] },
      { id: 'c', name: 'bp', unit: 'ratio', points: [{ ts: NOW, value: 0.84 }] }
    ])
    expect(groups.map((g) => g.unit)).toEqual(['delay', 'offsets', 'ratio'])
    expect(formatMetricValue('delay', 128)).toBe('128 s')
    expect(formatMetricValue('offsets', 42800)).toBe('42,800 offsets')
  })
})
