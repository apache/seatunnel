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

import type { Job, SourceProgressLagSnapshot, Vertex } from '@/service/job/types'
import type { RealtimeEdgePoint, RealtimeVertexPoint } from '@/service/realtime-metrics'
import type { LiveMetricPoint, LiveMetricSeries } from '@/components/live-metrics-chart/types'
import { extractVertexIdentifier } from './detail-metrics'

export type LagFreshness = 'fresh' | 'stale' | 'unavailable'
export type LagUnit = 's' | 'offsets'
export type LagMetricKey = 'event_to_emit_delay' | 'partition_offset_lag'
export type LagTrendDirection = 'rising' | 'falling' | 'steady' | 'unavailable'

export type LagDiagnosisKind =
  | 'downstream_bottleneck'
  | 'source_fetch_lag'
  | 'undetermined'
  | 'healthy'
  | 'stale_or_missing'

export interface SourceLagReading {
  vertexId: number
  vertexIdentifier: string
  vertexName: string
  shortName: string
  tablePaths: string[]
  metricKey: LagMetricKey
  unit: LagUnit
  /** Measured lag value in `unit` (`0` is a measured zero; `null` means unavailable). */
  value: number | null
  sampleTimeMs: number | null
  freshness: LagFreshness
  staleAgeMs: number | null
  /** Fetch-side diagnosis requires an explicit fresh event-to-fetch measurement. */
  fetchDelaySupported: boolean
  fetchDelayValue: number | null
  fetchDelaySampleTimeMs: number | null
  fetchDelayFreshness: LagFreshness
  syncPhase?: string
  nativePosition?: string
}

export interface DownstreamPathInfo {
  sourceVertexId: number
  vertexIds: Set<number>
  orderedVertexIds: number[]
  edgeTargetVertexIds: Set<number>
  edgeIds: Set<string>
  /** Downstream vertices reachable from more than one source vertex. */
  sharedVertexIds: Set<number>
}

export interface PathDiagnosis {
  kind: LagDiagnosisKind
  sourceVertexId: number
  bottleneckVertexId: number | null
  isSharedBottleneck: boolean
  maxWaitRatio: number | null
  maxQueueFillRatio: number | null
  maxQueueSize: number | null
  maxQueueCapacity: number | null
  bottleneckBusyRatio: number | null
  bottleneckEdgeTargetId: number | null
  pressureMissingOrStale: boolean
}

export interface SessionLagPoint {
  ts: number
  value: number | null
  fetchValue: number | null
}

export interface SessionLagTrend {
  delta: number | null
  direction: LagTrendDirection
  sampleCount: number
}

export const DEFAULT_LAG_STALE_MS = 30_000
export const DEFAULT_PRESSURE_STALE_MS = 30_000
export const SESSION_LAG_HISTORY_LIMIT = 90

const LAG_HIGH_SECONDS_THRESHOLD = 5
const LAG_HIGH_OFFSETS_THRESHOLD = 1
const DOWNSTREAM_WAIT_BOTTLENECK = 0.5
const DOWNSTREAM_FILL_BOTTLENECK = 0.8
const DOWNSTREAM_BUSY_BOTTLENECK = 0.8
const DOWNSTREAM_LOW_WAIT = 0.2
const DOWNSTREAM_LOW_FILL = 0.5

const parseFiniteNumber = (raw: unknown): number | null => {
  if (raw === null || raw === undefined || raw === '') return null
  const num = Number(raw)
  return Number.isFinite(num) && num >= 0 ? num : null
}

const roundOneDecimal = (v: number): number => Math.round(v * 10) / 10

const msToSeconds = (ms: number): number => roundOneDecimal(ms / 1000)

const isCdcLikeVertex = (vertex: Vertex): boolean => /cdc/i.test(vertex.vertexName || '')

const resolveFreshness = (
  hasValue: boolean,
  sampleTimeMs: number | null,
  nowMs: number,
  staleThresholdMs: number,
  explicitStale?: boolean,
  explicitFreshness?: LagFreshness,
  requireVerifiableTimestamp: boolean = false
): { freshness: LagFreshness; staleAgeMs: number | null } => {
  if (explicitFreshness === 'unavailable' || !hasValue) {
    return {
      freshness: explicitStale ? 'stale' : 'unavailable',
      staleAgeMs: sampleTimeMs !== null && nowMs >= sampleTimeMs ? nowMs - sampleTimeMs : null
    }
  }
  if (explicitFreshness === 'stale' || explicitStale === true) {
    return {
      freshness: 'stale',
      staleAgeMs: sampleTimeMs !== null && nowMs >= sampleTimeMs ? nowMs - sampleTimeMs : null
    }
  }
  if (sampleTimeMs !== null && sampleTimeMs > 0) {
    const ageMs = Math.max(0, nowMs - sampleTimeMs)
    if (ageMs > staleThresholdMs) {
      return { freshness: 'stale', staleAgeMs: ageMs }
    }
    return { freshness: 'fresh', staleAgeMs: ageMs }
  }
  if (requireVerifiableTimestamp && explicitFreshness !== 'fresh') {
    return { freshness: 'unavailable', staleAgeMs: null }
  }
  return { freshness: explicitFreshness || 'fresh', staleAgeMs: null }
}

const matchProgressForVertex = (
  vertex: Vertex,
  identifier: string,
  sources?: SourceProgressLagSnapshot[]
): SourceProgressLagSnapshot | undefined => {
  if (!sources?.length) return undefined
  return sources.find(
    (item) =>
      item.sourceVertexId === vertex.vertexId ||
      item.vertexId === vertex.vertexId ||
      (item.vertexIdentifier && item.vertexIdentifier === identifier) ||
      (item.sourceName && item.sourceName === vertex.vertexName)
  )
}

const shortSourceName = (vertex: Vertex): string => {
  const bracketMatch = vertex.vertexName?.match(/\[([^\]]+)\]/)
  if (bracketMatch?.[1]) {
    return bracketMatch[1]
  }
  return (
    extractVertexIdentifier(vertex.vertexName) || vertex.vertexName || `Source[${vertex.vertexId}]`
  )
}

/**
 * Extracts normalized per-source lag readings from either the additive STIP-30
 * `job.cdcProgress` contract or the per-vertex CDC/offset lag maps in `job.metrics`.
 *
 * Different units (`s` vs `offsets`) are kept explicit per reading, and missing/stale
 * readings are never collapsed into a measured zero.
 */
export const extractSourceLagReadings = (
  job: Partial<Job> | undefined,
  nowMs: number = Date.now(),
  staleThresholdMs: number = DEFAULT_LAG_STALE_MS
): SourceLagReading[] => {
  const vertices = job?.jobDag?.vertexInfoMap || []
  const sourceVertices = vertices.filter((v) => v.type === 'source')
  if (!sourceVertices.length) return []

  const metrics = job?.metrics
  const progressSources = job?.cdcProgress?.sources
  const readings: SourceLagReading[] = []

  for (const vertex of sourceVertices) {
    const identifier = extractVertexIdentifier(vertex.vertexName) || vertex.vertexName
    const progress = matchProgressForVertex(vertex, identifier, progressSources)

    if (progress) {
      const sampleTimeMs =
        parseFiniteNumber(progress.sampleTimeMs) ?? parseFiniteNumber(progress.observationTimeMs)
      const isOffset =
        progress.unit === 'offsets' ||
        (progress.offsetLag !== undefined &&
          progress.offsetLag !== null &&
          progress.eventToEmitDelayMs === undefined)

      let value: number | null = null
      let unit: LagUnit = 's'
      let metricKey: LagMetricKey = 'event_to_emit_delay'

      if (isOffset) {
        unit = 'offsets'
        metricKey = 'partition_offset_lag'
        const raw = parseFiniteNumber(progress.offsetLag) ?? parseFiniteNumber(progress.value)
        value = raw !== null ? Math.round(raw) : null
      } else {
        unit = 's'
        metricKey = 'event_to_emit_delay'
        const emitMs = parseFiniteNumber(progress.eventToEmitDelayMs)
        if (emitMs !== null) {
          value = msToSeconds(emitMs)
        } else {
          const rawVal = parseFiniteNumber(progress.value)
          if (rawVal !== null) {
            value = progress.unit === 'ms' ? msToSeconds(rawVal) : roundOneDecimal(rawVal)
          }
        }
      }

      const { freshness, staleAgeMs } = resolveFreshness(
        value !== null,
        sampleTimeMs,
        nowMs,
        staleThresholdMs,
        progress.stale,
        progress.freshness
      )

      const fetchMs = parseFiniteNumber(progress.eventToFetchDelayMs)
      const fetchSupported =
        !isOffset && (progress.eventToFetchSupported === true || fetchMs !== null)
      const fetchValue = fetchMs !== null ? msToSeconds(fetchMs) : null
      const fetchFreshnessResult = fetchSupported
        ? resolveFreshness(
            fetchValue !== null,
            sampleTimeMs,
            nowMs,
            staleThresholdMs,
            progress.eventToFetchFresh === false || progress.stale,
            progress.eventToFetchFresh === true ? 'fresh' : progress.freshness,
            progress.eventToFetchFresh !== true
          )
        : { freshness: 'unavailable' as LagFreshness, staleAgeMs: null }

      readings.push({
        vertexId: vertex.vertexId,
        vertexIdentifier: identifier,
        vertexName: vertex.vertexName,
        shortName: shortSourceName(vertex),
        tablePaths: vertex.tablePaths || [],
        metricKey,
        unit,
        value: freshness === 'fresh' ? value : value,
        sampleTimeMs,
        freshness,
        staleAgeMs,
        fetchDelaySupported: fetchSupported,
        fetchDelayValue: fetchValue,
        fetchDelaySampleTimeMs: fetchSupported ? sampleTimeMs : null,
        fetchDelayFreshness: fetchFreshnessResult.freshness,
        syncPhase: progress.syncPhase,
        nativePosition: progress.nativePosition
      })
      continue
    }

    const emitDelayMs = parseFiniteNumber(metrics?.CDCRecordEmitDelayPerVertex?.[identifier])
    const emitTsMs = parseFiniteNumber(metrics?.CDCRecordEmitDelayTimestampPerVertex?.[identifier])
    const fetchDelayMs = parseFiniteNumber(metrics?.CDCRecordFetchDelayPerVertex?.[identifier])
    const fetchTsMs = parseFiniteNumber(
      metrics?.CDCRecordFetchDelayTimestampPerVertex?.[identifier]
    )
    const offsetLag = parseFiniteNumber(metrics?.SourceOffsetLagPerVertex?.[identifier])
    const offsetTsMs = parseFiniteNumber(metrics?.SourceOffsetLagTimestampPerVertex?.[identifier])

    if (emitDelayMs !== null) {
      const { freshness, staleAgeMs } = resolveFreshness(true, emitTsMs, nowMs, staleThresholdMs)
      const fetchSupported = fetchDelayMs !== null
      // Never borrow the emit timestamp for fetch delay; require fetch delay's own fresh timestamp.
      const fetchState = fetchSupported
        ? resolveFreshness(true, fetchTsMs, nowMs, staleThresholdMs, undefined, undefined, true)
        : { freshness: 'unavailable' as LagFreshness, staleAgeMs: null }
      readings.push({
        vertexId: vertex.vertexId,
        vertexIdentifier: identifier,
        vertexName: vertex.vertexName,
        shortName: shortSourceName(vertex),
        tablePaths: vertex.tablePaths || [],
        metricKey: 'event_to_emit_delay',
        unit: 's',
        value: msToSeconds(emitDelayMs),
        sampleTimeMs: emitTsMs,
        freshness,
        staleAgeMs,
        fetchDelaySupported: fetchSupported,
        fetchDelayValue: fetchDelayMs !== null ? msToSeconds(fetchDelayMs) : null,
        fetchDelaySampleTimeMs: fetchTsMs,
        fetchDelayFreshness: fetchState.freshness
      })
      continue
    }

    if (offsetLag !== null) {
      const { freshness, staleAgeMs } = resolveFreshness(true, offsetTsMs, nowMs, staleThresholdMs)
      readings.push({
        vertexId: vertex.vertexId,
        vertexIdentifier: identifier,
        vertexName: vertex.vertexName,
        shortName: shortSourceName(vertex),
        tablePaths: vertex.tablePaths || [],
        metricKey: 'partition_offset_lag',
        unit: 'offsets',
        value: Math.round(offsetLag),
        sampleTimeMs: offsetTsMs,
        freshness,
        staleAgeMs,
        fetchDelaySupported: false,
        fetchDelayValue: null,
        fetchDelaySampleTimeMs: null,
        fetchDelayFreshness: 'unavailable'
      })
      continue
    }

    // If a CDC source vertex is present on a running job without lag telemetry yet,
    // surface an explicit unavailable state instead of hiding or showing 0.
    if (
      isCdcLikeVertex(vertex) &&
      (progressSources !== undefined || job?.jobStatus === 'RUNNING')
    ) {
      readings.push({
        vertexId: vertex.vertexId,
        vertexIdentifier: identifier,
        vertexName: vertex.vertexName,
        shortName: shortSourceName(vertex),
        tablePaths: vertex.tablePaths || [],
        metricKey: 'event_to_emit_delay',
        unit: 's',
        value: null,
        sampleTimeMs: null,
        freshness: 'unavailable',
        staleAgeMs: null,
        fetchDelaySupported: false,
        fetchDelayValue: null,
        fetchDelaySampleTimeMs: null,
        fetchDelayFreshness: 'unavailable'
      })
    }
  }

  return readings
}

/**
 * Computes the downstream DAG path reachable from `sourceVertexId` and identifies
 * shared downstream vertices that receive input from more than one source.
 */
export const computeDownstreamPath = (
  jobDag: Job['jobDag'] | undefined,
  sourceVertexId: number
): DownstreamPathInfo => {
  const vertices = jobDag?.vertexInfoMap || []
  const edgeMap = jobDag?.pipelineEdges || {}

  const outgoing = new Map<number, Array<{ target: number; edgeId: string }>>()
  const inDegree = new Map<number, number>()

  for (const pipelineId of Object.keys(edgeMap)) {
    const edges = edgeMap[pipelineId] || []
    for (const edge of edges) {
      const from = Number(edge.inputVertexId)
      const to = Number(edge.targetVertexId)
      const edgeId = `edge-${pipelineId}-${from}-${to}`
      const list = outgoing.get(from) || []
      list.push({ target: to, edgeId })
      outgoing.set(from, list)
      inDegree.set(to, (inDegree.get(to) || 0) + 1)
    }
  }

  // Count how many distinct source vertices can reach each vertex.
  const reachableSourceCount = new Map<number, number>()
  const sources = vertices.filter((v) => v.type === 'source')
  for (const src of sources) {
    const seen = new Set<number>([src.vertexId])
    const queue = [src.vertexId]
    while (queue.length) {
      const cur = queue.shift()!
      for (const next of outgoing.get(cur) || []) {
        if (!seen.has(next.target)) {
          seen.add(next.target)
          queue.push(next.target)
          reachableSourceCount.set(next.target, (reachableSourceCount.get(next.target) || 0) + 1)
        }
      }
    }
  }

  const vertexIds = new Set<number>([sourceVertexId])
  const orderedVertexIds: number[] = [sourceVertexId]
  const edgeTargetVertexIds = new Set<number>()
  const edgeIds = new Set<string>()
  const sharedVertexIds = new Set<number>()

  const bfs = [sourceVertexId]
  while (bfs.length) {
    const cur = bfs.shift()!
    for (const next of outgoing.get(cur) || []) {
      edgeIds.add(next.edgeId)
      edgeTargetVertexIds.add(next.target)
      if (!vertexIds.has(next.target)) {
        vertexIds.add(next.target)
        orderedVertexIds.push(next.target)
        bfs.push(next.target)
      }
      if (
        (reachableSourceCount.get(next.target) || 0) > 1 ||
        (inDegree.get(next.target) || 0) > 1
      ) {
        sharedVertexIds.add(next.target)
      }
    }
  }

  return {
    sourceVertexId,
    vertexIds,
    orderedVertexIds,
    edgeTargetVertexIds,
    edgeIds,
    sharedVertexIds
  }
}

const isPointFresh = (ts: number | undefined, nowMs: number, staleThresholdMs: number): boolean => {
  if (typeof ts !== 'number' || !Number.isFinite(ts) || ts <= 0) return true
  return nowMs - ts <= staleThresholdMs
}

const vertexBusyRatio = (
  vertex: Vertex | undefined,
  point: RealtimeVertexPoint | undefined
): number | null => {
  if (!vertex || !point) return null
  if (vertex.type === 'source') return point.sourceReadRatio
  if (vertex.type === 'transform') return point.transformBusyRatio
  if (vertex.type === 'sink') return point.sinkBusyRatio
  return null
}

/**
 * Evaluates the focused source's lag reading together with fresh downstream pressure
 * telemetry on its path only (ignoring unrelated branches).
 *
 * Rules aligned with #14317 review:
 * - Missing or stale lag never blames a vertex.
 * - Missing or stale pressure samples leave the cause undetermined.
 * - Fetch-side diagnosis is reported ONLY when the connector supplies a fresh
 *   event-to-fetch measurement with defined timestamp semantics and low downstream pressure.
 * - Pressure on a shared downstream vertex is marked `isSharedBottleneck = true`.
 */
export const diagnoseSourceLagPath = (
  reading: SourceLagReading,
  path: DownstreamPathInfo,
  vertices: Vertex[],
  realtimeVertexStats: Record<number, RealtimeVertexPoint> | undefined,
  realtimeEdgeStats: Record<number, RealtimeEdgePoint> | undefined,
  nowMs: number = Date.now(),
  pressureStaleThresholdMs: number = DEFAULT_PRESSURE_STALE_MS
): PathDiagnosis => {
  const base: PathDiagnosis = {
    kind: 'undetermined',
    sourceVertexId: reading.vertexId,
    bottleneckVertexId: null,
    isSharedBottleneck: false,
    maxWaitRatio: null,
    maxQueueFillRatio: null,
    maxQueueSize: null,
    maxQueueCapacity: null,
    bottleneckBusyRatio: null,
    bottleneckEdgeTargetId: null,
    pressureMissingOrStale: false
  }

  if (reading.freshness !== 'fresh' || reading.value === null) {
    return { ...base, kind: 'stale_or_missing' }
  }

  const lagThreshold =
    reading.unit === 's' ? LAG_HIGH_SECONDS_THRESHOLD : LAG_HIGH_OFFSETS_THRESHOLD
  const isLagging = reading.value >= lagThreshold

  const vertexById = new Map(vertices.map((v) => [v.vertexId, v]))
  const downstreamTargets = Array.from(path.edgeTargetVertexIds)

  let freshEdgeCount = 0
  let maxWait = -1
  let maxFill = -1
  let maxQueueSize: number | null = null
  let maxQueueCapacity: number | null = null
  let worstEdgeTargetId: number | null = null
  let worstEdgeBusyRatio: number | null = null

  for (const targetId of downstreamTargets) {
    const edgePoint = realtimeEdgeStats?.[targetId]
    if (!edgePoint || !isPointFresh(edgePoint.ts, nowMs, pressureStaleThresholdMs)) {
      continue
    }
    freshEdgeCount++
    const wait = edgePoint.bpRatio ?? 0
    const fill = edgePoint.queueFillRatio ?? 0
    const targetVertex = vertexById.get(targetId)
    const targetVertexPoint = realtimeVertexStats?.[targetId]
    const targetBusy =
      targetVertexPoint && isPointFresh(targetVertexPoint.ts, nowMs, pressureStaleThresholdMs)
        ? vertexBusyRatio(targetVertex, targetVertexPoint)
        : null

    const score = wait * 2 + fill + (targetBusy ?? 0) * 0.5
    const prevScore =
      (maxWait < 0 ? 0 : maxWait * 2) +
      (maxFill < 0 ? 0 : maxFill) +
      (worstEdgeBusyRatio ?? 0) * 0.5

    if (worstEdgeTargetId === null || score > prevScore) {
      maxWait = wait
      maxFill = fill
      maxQueueSize = edgePoint.queueSize
      maxQueueCapacity = edgePoint.queueCapacity
      worstEdgeTargetId = targetId
      worstEdgeBusyRatio = targetBusy
    }
  }

  const hasDownstreamEdges = downstreamTargets.length > 0
  const pressureMissingOrStale = hasDownstreamEdges && freshEdgeCount === 0

  if (!isLagging) {
    return {
      ...base,
      kind: 'healthy',
      maxWaitRatio: maxWait >= 0 ? maxWait : null,
      maxQueueFillRatio: maxFill >= 0 ? maxFill : null,
      maxQueueSize,
      maxQueueCapacity,
      bottleneckBusyRatio: worstEdgeBusyRatio,
      bottleneckEdgeTargetId: worstEdgeTargetId,
      pressureMissingOrStale
    }
  }

  if (pressureMissingOrStale) {
    return {
      ...base,
      kind: 'undetermined',
      pressureMissingOrStale: true
    }
  }

  // Downstream bottleneck check along focused path only.
  const hasDownstreamBottleneck =
    worstEdgeTargetId !== null &&
    (maxWait >= DOWNSTREAM_WAIT_BOTTLENECK ||
      (maxFill >= DOWNSTREAM_FILL_BOTTLENECK &&
        (worstEdgeBusyRatio === null || worstEdgeBusyRatio >= DOWNSTREAM_BUSY_BOTTLENECK)))

  if (hasDownstreamBottleneck && worstEdgeTargetId !== null) {
    return {
      ...base,
      kind: 'downstream_bottleneck',
      bottleneckVertexId: worstEdgeTargetId,
      isSharedBottleneck: path.sharedVertexIds.has(worstEdgeTargetId),
      maxWaitRatio: maxWait,
      maxQueueFillRatio: maxFill,
      maxQueueSize,
      maxQueueCapacity,
      bottleneckBusyRatio: worstEdgeBusyRatio,
      bottleneckEdgeTargetId: worstEdgeTargetId,
      pressureMissingOrStale: false
    }
  }

  // Low downstream pressure: diagnose fetch-side lag ONLY with fresh event-to-fetch evidence.
  const lowDownstreamPressure =
    !hasDownstreamEdges || (maxWait < DOWNSTREAM_LOW_WAIT && maxFill < DOWNSTREAM_LOW_FILL)

  if (
    lowDownstreamPressure &&
    reading.unit === 's' &&
    reading.fetchDelaySupported &&
    reading.fetchDelayFreshness === 'fresh' &&
    reading.fetchDelayValue !== null &&
    reading.fetchDelayValue >= reading.value * 0.5
  ) {
    const sourcePoint = realtimeVertexStats?.[reading.vertexId]
    const sourceBusy =
      sourcePoint && isPointFresh(sourcePoint.ts, nowMs, pressureStaleThresholdMs)
        ? sourcePoint.sourceReadRatio
        : null
    return {
      ...base,
      kind: 'source_fetch_lag',
      bottleneckVertexId: reading.vertexId,
      isSharedBottleneck: false,
      maxWaitRatio: maxWait >= 0 ? maxWait : null,
      maxQueueFillRatio: maxFill >= 0 ? maxFill : null,
      maxQueueSize,
      maxQueueCapacity,
      bottleneckBusyRatio: sourceBusy,
      bottleneckEdgeTargetId: worstEdgeTargetId,
      pressureMissingOrStale: false
    }
  }

  return {
    ...base,
    kind: 'undetermined',
    maxWaitRatio: maxWait >= 0 ? maxWait : null,
    maxQueueFillRatio: maxFill >= 0 ? maxFill : null,
    maxQueueSize,
    maxQueueCapacity,
    bottleneckBusyRatio: worstEdgeBusyRatio,
    bottleneckEdgeTargetId: worstEdgeTargetId,
    pressureMissingOrStale: false
  }
}

export const appendSessionLagSamples = (
  history: Record<number, SessionLagPoint[]>,
  readings: SourceLagReading[],
  nowMs: number = Date.now(),
  limit: number = SESSION_LAG_HISTORY_LIMIT
): Record<number, SessionLagPoint[]> => {
  const next: Record<number, SessionLagPoint[]> = { ...history }
  for (const reading of readings) {
    const ts = reading.sampleTimeMs && reading.sampleTimeMs > 0 ? reading.sampleTimeMs : nowMs
    const existing = next[reading.vertexId] || []
    const last = existing[existing.length - 1]
    const value = reading.freshness === 'fresh' ? reading.value : null
    const fetchValue =
      reading.fetchDelaySupported && reading.fetchDelayFreshness === 'fresh'
        ? reading.fetchDelayValue
        : null
    if (last && last.ts === ts && last.value === value && last.fetchValue === fetchValue) {
      continue
    }
    const updated = [...existing, { ts, value, fetchValue }]
    next[reading.vertexId] = updated.length > limit ? updated.slice(-limit) : updated
  }
  return next
}

export const computeSessionLagTrend = (points: SessionLagPoint[] | undefined): SessionLagTrend => {
  const valid = (points || []).filter(
    (p): p is SessionLagPoint & { value: number } => p.value !== null
  )
  if (valid.length < 2) {
    return { delta: null, direction: 'unavailable', sampleCount: valid.length }
  }
  const delta = roundOneDecimal(valid[valid.length - 1].value - valid[0].value)
  const direction: LagTrendDirection = delta > 0.5 ? 'rising' : delta < -0.5 ? 'falling' : 'steady'
  return { delta, direction, sampleCount: valid.length }
}

export const sourceLagSeriesId = (
  vertexId: number,
  field: 'eventToEmitDelay' | 'eventToFetchDelay' | 'offsetLag'
): string => `source_lag:${vertexId}:${field}`

export const buildSessionLagSeries = (
  reading: SourceLagReading,
  field: 'eventToEmitDelay' | 'eventToFetchDelay' | 'offsetLag',
  label: string,
  history: SessionLagPoint[] | undefined
): LiveMetricSeries => {
  const unit = field === 'offsetLag' ? 'offsets' : 'delay'
  const points: LiveMetricPoint[] = (history || [])
    .map((p) => {
      const val = field === 'eventToFetchDelay' ? p.fetchValue : p.value
      return val === null ? null : { ts: p.ts, value: val }
    })
    .filter((p): p is LiveMetricPoint => p !== null)

  return {
    id: sourceLagSeriesId(reading.vertexId, field),
    name: `${reading.shortName} · ${label}`,
    fullName: `${reading.vertexName} · ${label}`,
    unit,
    points
  }
}

export const formatLagValue = (value: number | null, unit: LagUnit): string => {
  if (value === null || !Number.isFinite(value)) return '—'
  if (unit === 'offsets') {
    return `${Math.round(value).toLocaleString('en-US')} offsets`
  }
  return Number.isInteger(value) ? `${value} s` : `${value.toFixed(1)} s`
}

export const formatSampleClock = (ts: number | null): string => {
  if (!ts || !Number.isFinite(ts) || ts <= 0) return '—'
  return new Date(ts).toLocaleTimeString(undefined, {
    hour: '2-digit',
    minute: '2-digit',
    second: '2-digit',
    hour12: false
  })
}
