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

import {
  NTabs,
  NTabPane,
  NDivider,
  NTag,
  NDataTable,
  type DataTableColumns,
  NDrawer,
  NDrawerContent,
  NButton,
  NSpace,
  NResult,
  useMessage
} from 'naive-ui'
import { computed, defineComponent, onUnmounted, reactive, ref, watch } from 'vue'
import { getJobInfo } from '@/service/job'
import { useRoute } from 'vue-router'
import type { Job, Vertex } from '@/service/job/types'
import { useI18n } from 'vue-i18n'
import { getRemainTime } from '@/utils/time'
import { parse } from 'date-fns'
import DAG, { type DagEdgeInfo, type DagSourceLagBadge } from '@/components/directed-acyclic-graph'
import LiveMetricsBoard from '@/components/live-metrics-chart/board'
import { getColorFromStatus } from '@/utils/getTypeFromStatus'
import './detail.scss'
import Configuration from '@/components/configuration'
import JobLog from '@/components/job-log'
import Checkpoints from '@/views/jobs/checkpoints'
import {
  REALTIME_POLL_INTERVAL_MS,
  REALTIME_WINDOW_MS_DEFAULT,
  describeRealtimeFetchError,
  effectiveRealtimeWindowMs,
  fetchJobRealtimeMetrics,
  type RealtimeEdgesResponse,
  type RealtimeEdgePoint,
  type RealtimeVerticesResponse,
  type RealtimeVertexPoint
} from '@/service/realtime-metrics'
import {
  readVertexMetricValue,
  collectVertexMetrics,
  extractVertexIdentifier
} from './detail-metrics'
import {
  LIVE_METRICS_PIN_LIMIT,
  useLiveMetricsPinStore,
  type PinnedMetricRef
} from '@/store/live-metrics-pin'
import {
  buildSeriesFromEdgePoints,
  buildSeriesFromVertexPoints,
  decodeTargetVertexId,
  edgePinFields,
  edgeSeriesId,
  resolvePinnedSeries,
  shortOperatorLabel,
  vertexPinFields,
  vertexSeriesId
} from './detail-live-metrics'
import {
  appendSessionLagSamples,
  buildSessionLagSeries,
  computeDownstreamPath,
  computeSessionLagTrend,
  diagnoseSourceLagPath,
  extractSourceLagReadings,
  formatLagValue,
  formatSampleClock,
  sourceLagSeriesId,
  type SessionLagPoint,
  type SourceLagReading
} from './detail-source-lag'

export default defineComponent({
  setup() {
    const { t } = useI18n()
    const route = useRoute()
    const message = useMessage()
    const pinStore = useLiveMetricsPinStore()

    const jobId = route.params.jobId as string
    pinStore.ensureJob(jobId)
    const job = reactive({} as Job)
    const missing = ref(false)
    const loadError = ref('')
    const duration = ref('')
    const lastSnapshotAt = ref<number | null>(null)
    const sessionLagHistory = ref<Record<number, SessionLagPoint[]>>({})
    const focusedSourceId = ref<number | null>(null)
    const pathFocusActive = ref(true)
    let timer: NodeJS.Timeout
    let fetchTimer: NodeJS.Timeout
    let statusLessSeen = false
    let lastRefreshError = ''
    const fetch = async () => {
      try {
        const res = await getJobInfo(jobId)
        if (res.found === false) {
          missing.value = true
          loadError.value = ''
          clearInterval(timer)
          clearTimeout(fetchTimer)
          pinStore.clear()
          return
        }
        if (!res.jobStatus) {
          // Older servers omit the marker. Tolerate one status-less response during a
          // master failover, then treat a repeat as a missing job.
          if (!statusLessSeen) {
            statusLessSeen = true
            fetchTimer = setTimeout(fetch, 5000)
            return
          }
          missing.value = true
          loadError.value = ''
          clearInterval(timer)
          clearTimeout(fetchTimer)
          pinStore.clear()
          return
        }
        statusLessSeen = false
        lastRefreshError = ''
        loadError.value = ''
        Object.assign(job, res)
        const nowMs = Date.now()
        lastSnapshotAt.value = nowMs
        const latestReadings = extractSourceLagReadings(job, nowMs)
        if (latestReadings.length) {
          sessionLagHistory.value = appendSessionLagSamples(
            sessionLagHistory.value,
            latestReadings,
            nowMs
          )
          if (
            focusedSourceId.value === null ||
            !latestReadings.some((r) => r.vertexId === focusedSourceId.value)
          ) {
            const firstLagging =
              latestReadings.find((r) => r.freshness === 'fresh' && (r.value ?? 0) > 0) ||
              latestReadings[0]
            focusedSourceId.value = firstLagging?.vertexId ?? null
          }
        } else {
          focusedSourceId.value = null
        }
        clearInterval(timer)
        const d = parse(res.createTime, 'yyyy-MM-dd HH:mm:ss', new Date())
        duration.value = getRemainTime(Math.abs(Date.now() - d.getTime()))
        if (isTerminalState(job.jobStatus)) {
          clearTimeout(fetchTimer)
          pinStore.clear()
          return
        }
        fetchTimer = setTimeout(fetch, 5000)
        if (isRunningState(job.jobStatus)) {
          timer = setInterval(() => {
            duration.value = getRemainTime(Math.abs(Date.now() - d.getTime()))
          }, 1000)
        }
      } catch (e) {
        const error = e instanceof Error ? e.message : String(e)
        clearInterval(timer)
        clearTimeout(fetchTimer)
        if (!job.jobStatus) {
          loadError.value = error
          pinStore.clear()
          return
        }
        loadError.value = ''
        if (lastRefreshError !== error) {
          lastRefreshError = error
          message.warning(t('detail.loadError.refresh', { jobId, error }))
        }
        fetchTimer = setTimeout(fetch, 5000)
      }
    }

    fetch()

    const select = ref('Overview')
    const change = () => {
      console.log(select.value)
    }
    watch(() => select.value, change)

    // Clear the timer when the component is uninstalled
    onUnmounted(() => {
      clearInterval(timer)
      clearTimeout(fetchTimer)
      clearInterval(realtimeTimer)
      pinStore.clear()
    })

    const isTerminalState = (status: string) => {
      return ['FINISHED', 'FAILED', 'CANCELED', 'SAVEPOINT_DONE'].includes(status)
    }

    const isRunningState = (status: string) => {
      return status === 'RUNNING'
    }

    const tableData = computed(() => {
      return job.jobDag?.vertexInfoMap?.filter((v) => v.type !== 'transform') || []
    })
    const formatNumber = (val: number): number => {
      if (Number.isInteger(val)) return val
      return Math.round(val * 100) / 100
    }
    const sourceCell = (
      row: Vertex,
      key:
        | 'TableSourceReceivedBytes'
        | 'TableSourceReceivedCount'
        | 'TableSourceReceivedQPS'
        | 'TableSourceReceivedBytesPerSeconds'
    ) => {
      if (row.type === 'source') {
        const val = row.tablePaths.reduce(
          (s, path) => s + readVertexMetricValue(job.metrics?.[key], row, path),
          0
        )
        return formatNumber(val)
      }
      return 0
    }

    const sinkCell = (
      row: Vertex,
      key:
        | 'TableSinkWriteBytes'
        | 'TableSinkWriteCount'
        | 'TableSinkWriteQPS'
        | 'TableSinkWriteBytesPerSeconds'
    ) => {
      if (row.type === 'sink') {
        const val = row.tablePaths.reduce(
          (s, path) => s + readVertexMetricValue(job.metrics?.[key], row, path),
          0
        )
        return formatNumber(val)
      }
      return 0
    }
    const flushSignalQpsCell = (row: Vertex) => {
      const vertexId = extractVertexIdentifier(row.vertexName) || row.vertexName
      if (row.type === 'source') {
        return formatNumber(Number(job.metrics?.FlushSignalQPSPerVertex?.[vertexId]) || 0)
      }
      if (row.type === 'sink') {
        return formatNumber(Number(job.metrics?.FlushSignalSinkQPSPerVertex?.[vertexId]) || 0)
      }
      return '--'
    }

    const columns: DataTableColumns<Vertex> = [
      {
        title: t('detail.table.name'),
        key: 'vertexName'
      },
      {
        title: t('detail.table.receivedBytes'),
        key: 'key',
        render: (row) => sourceCell(row, 'TableSourceReceivedBytes')
      },
      {
        title: t('detail.table.writeBytes'),
        key: 'key',
        render: (row) => sinkCell(row, 'TableSinkWriteBytes')
      },
      {
        title: t('detail.table.receivedCount'),
        key: 'key',
        render: (row) => sourceCell(row, 'TableSourceReceivedCount')
      },
      {
        title: t('detail.table.writeCount'),
        key: 'key',
        render: (row) => sinkCell(row, 'TableSinkWriteCount')
      },
      {
        title: t('detail.table.receivedQps'),
        key: 'key',
        render: (row) => sourceCell(row, 'TableSourceReceivedQPS')
      },
      {
        title: t('detail.table.writeQps'),
        key: 'key',
        render: (row) => sinkCell(row, 'TableSinkWriteQPS')
      },
      {
        title: t('detail.table.receivedBytesPerSecond'),
        key: 'key',
        render: (row) => sourceCell(row, 'TableSourceReceivedBytesPerSeconds')
      },
      {
        title: t('detail.table.writeBytesPerSecond'),
        key: 'key',
        render: (row) => sinkCell(row, 'TableSinkWriteBytesPerSeconds')
      },
      {
        title: 'Flush Signal QPS',
        key: 'key',
        render: (row) => flushSignalQpsCell(row)
      }
    ]

    const focusedId = ref(0)
    const focusedEdge = ref<DagEdgeInfo>()
    const drawerShow = ref(false)
    const onFocus = (vertex?: Vertex) => {
      focusedEdge.value = undefined
      if (vertex) {
        drawerShow.value = true
        focusedId.value = vertex.vertexId
      } else {
        drawerShow.value = false
        focusedId.value = 0
      }
    }
    const onEdgeFocus = (edge?: DagEdgeInfo) => {
      focusedId.value = 0
      if (edge) {
        focusedEdge.value = edge
        drawerShow.value = true
      } else {
        focusedEdge.value = undefined
        if (!focusedId.value) {
          drawerShow.value = false
        }
      }
    }
    const onDrawerClose = () => {
      drawerShow.value = false
      focusedId.value = 0
      focusedEdge.value = undefined
    }

    const realtimeEdges = ref<RealtimeEdgesResponse>()
    const realtimeVertices = ref<RealtimeVerticesResponse>()
    const realtimeTick = ref(0)
    const realtimeWindowMs = REALTIME_WINDOW_MS_DEFAULT
    const realtimeError = ref<string | null>(null)
    const realtimeConsecutiveErrors = ref(0)
    let realtimeTimer: NodeJS.Timeout
    const fetchRealtime = async () => {
      if (!isRunningState(job.jobStatus)) return
      if (select.value !== 'Overview') return
      try {
        const { edges, vertices } = await fetchJobRealtimeMetrics(jobId, realtimeWindowMs)
        realtimeEdges.value = edges
        realtimeVertices.value = vertices
        realtimeTick.value++
        realtimeError.value = null
        realtimeConsecutiveErrors.value = 0
      } catch (e) {
        realtimeConsecutiveErrors.value++
        realtimeError.value = describeRealtimeFetchError(e)
        if (realtimeConsecutiveErrors.value === 1) {
          console.warn('Fetch realtime metrics failed:', e)
        }
      }
    }
    const startRealtimePolling = () => {
      clearInterval(realtimeTimer)
      fetchRealtime()
      realtimeTimer = setInterval(fetchRealtime, REALTIME_POLL_INTERVAL_MS)
    }
    const stopRealtimePolling = () => {
      clearInterval(realtimeTimer)
    }
    watch(
      () => [job.jobStatus, select.value],
      () => {
        if (isRunningState(job.jobStatus) && select.value === 'Overview') {
          startRealtimePolling()
        } else {
          stopRealtimePolling()
        }
      }
    )

    const realtimeEdgeStats = computed<Record<number, RealtimeEdgePoint>>(() => {
      const stats: Record<number, RealtimeEdgePoint> = {}
      const edges = realtimeEdges.value?.edges || []
      edges.forEach((e) => {
        const last = e.points?.[e.points.length - 1]
        if (!last) return
        const key = e.targetVertexId ?? decodeTargetVertexId(e.queueId)
        if (key === undefined) return
        stats[key] = last
      })
      return stats
    })

    const realtimeVertexStats = computed<Record<number, RealtimeVertexPoint>>(() => {
      const stats: Record<number, RealtimeVertexPoint> = {}
      const vertices = realtimeVertices.value?.vertices || []
      vertices.forEach((v) => {
        const last = v.points?.[v.points.length - 1]
        if (last) stats[v.vertexId] = last
      })
      return stats
    })

    const realtimeSeriesLimit = computed(() => {
      const bucketMs = realtimeEdges.value?.bucketMs || realtimeVertices.value?.bucketMs || 5000
      const effectiveWindowMs = effectiveRealtimeWindowMs(realtimeWindowMs)
      const safeBucketMs = Math.max(1, bucketMs)
      return Math.max(1, Math.ceil(effectiveWindowMs / safeBucketMs) + 1)
    })

    const vertexNameById = computed(() => {
      const map: Record<number, string> = {}
      job.jobDag?.vertexInfoMap?.forEach((v) => {
        map[v.vertexId] = v.vertexName
      })
      return map
    })

    const sourceLagReadings = computed<SourceLagReading[]>(() => {
      void realtimeTick.value
      return extractSourceLagReadings(job, lastSnapshotAt.value ?? Date.now())
    })

    const pinnedSeries = computed(() => {
      // depend on realtimeTick so chart refreshes with poll
      void realtimeTick.value
      return resolvePinnedSeries(
        pinStore.pins,
        realtimeVertices.value,
        realtimeEdges.value,
        vertexNameById.value,
        realtimeSeriesLimit.value,
        sourceLagReadings.value,
        sessionLagHistory.value
      )
    })

    const focusedSourceReading = computed<SourceLagReading | undefined>(() => {
      if (!sourceLagReadings.value.length) return undefined
      if (focusedSourceId.value !== null) {
        const match = sourceLagReadings.value.find((r) => r.vertexId === focusedSourceId.value)
        if (match) return match
      }
      return sourceLagReadings.value[0]
    })

    const focusedDownstreamPath = computed(() => {
      const reading = focusedSourceReading.value
      if (!reading) return undefined
      return computeDownstreamPath(job.jobDag, reading.vertexId)
    })

    const focusedDiagnosis = computed(() => {
      const reading = focusedSourceReading.value
      const path = focusedDownstreamPath.value
      if (!reading || !path) return undefined
      return diagnoseSourceLagPath(
        reading,
        path,
        job.jobDag?.vertexInfoMap || [],
        realtimeVertexStats.value,
        realtimeEdgeStats.value,
        lastSnapshotAt.value ?? Date.now()
      )
    })

    const dagFocusedPathVertexIds = computed<number[] | undefined>(() => {
      if (!pathFocusActive.value || !focusedDownstreamPath.value) return undefined
      const totalVertices = job.jobDag?.vertexInfoMap?.length || 0
      if (focusedDownstreamPath.value.vertexIds.size >= totalVertices) return undefined
      return Array.from(focusedDownstreamPath.value.vertexIds)
    })

    const dagSharedVertexIds = computed<number[]>(() => {
      return focusedDownstreamPath.value
        ? Array.from(focusedDownstreamPath.value.sharedVertexIds)
        : []
    })

    const dagSourceLagBadges = computed<Record<number, DagSourceLagBadge>>(() => {
      const badges: Record<number, DagSourceLagBadge> = {}
      sourceLagReadings.value.forEach((reading) => {
        if (reading.freshness !== 'fresh' || reading.value === null) {
          badges[reading.vertexId] = {
            text: `Lag —`,
            tone: 'muted'
          }
          return
        }
        const high =
          (reading.unit === 's' && reading.value >= 30) ||
          (reading.unit === 'offsets' && reading.value >= 1000)
        badges[reading.vertexId] = {
          text: `Lag ${formatLagValue(reading.value, reading.unit)}`,
          tone: reading.value === 0 ? 'success' : high ? 'error' : 'warning'
        }
      })
      return badges
    })

    const unitTitles = computed(() => ({
      delay: t('detail.liveMetrics.unitDelay'),
      offsets: t('detail.liveMetrics.unitOffsets'),
      ratio: t('detail.liveMetrics.unitRatio'),
      duration: t('detail.liveMetrics.unitDuration'),
      count: t('detail.liveMetrics.unitCount')
    }))

    const onSelectSourceLag = (reading: SourceLagReading) => {
      focusedSourceId.value = reading.vertexId
      pathFocusActive.value = true
    }

    const onPinFocusedPath = () => {
      const reading = focusedSourceReading.value
      const diag = focusedDiagnosis.value
      if (!reading) return
      const candidates: PinnedMetricRef[] = []
      const primaryField = reading.unit === 'offsets' ? 'offsetLag' : 'eventToEmitDelay'
      const primaryLabel =
        reading.unit === 'offsets'
          ? t('detail.sourceLag.metricOffsetLag')
          : t('detail.sourceLag.metricEventToEmit')
      candidates.push({
        id: sourceLagSeriesId(reading.vertexId, primaryField),
        name: `${reading.shortName} · ${primaryLabel}`,
        kind: 'source_lag',
        targetId: reading.vertexId,
        field: primaryField
      })
      if (reading.fetchDelaySupported && reading.unit === 's') {
        candidates.push({
          id: sourceLagSeriesId(reading.vertexId, 'eventToFetchDelay'),
          name: `${reading.shortName} · ${t('detail.sourceLag.metricEventToFetch')}`,
          kind: 'source_lag',
          targetId: reading.vertexId,
          field: 'eventToFetchDelay'
        })
      }
      if (diag?.bottleneckEdgeTargetId !== null && diag?.bottleneckEdgeTargetId !== undefined) {
        const targetName = shortOperatorLabel(
          vertexNameById.value[diag.bottleneckEdgeTargetId] || String(diag.bottleneckEdgeTargetId)
        )
        candidates.push(
          {
            id: edgeSeriesId(diag.bottleneckEdgeTargetId, 'bpRatio'),
            name: `→ ${targetName} · ${t('detail.observability.bpRatio')}`,
            kind: 'edge',
            targetId: diag.bottleneckEdgeTargetId,
            field: 'bpRatio'
          },
          {
            id: edgeSeriesId(diag.bottleneckEdgeTargetId, 'queueFillRatio'),
            name: `→ ${targetName} · ${t('detail.observability.queueFillRatio')}`,
            kind: 'edge',
            targetId: diag.bottleneckEdgeTargetId,
            field: 'queueFillRatio'
          }
        )
      }
      if (diag?.bottleneckVertexId !== null && diag?.bottleneckVertexId !== undefined) {
        const bVertex = job.jobDag?.vertexInfoMap?.find(
          (v) => v.vertexId === diag.bottleneckVertexId
        )
        if (bVertex) {
          const field =
            bVertex.type === 'source'
              ? { field: 'sourceReadRatio', label: t('detail.observability.sourceReadRatio') }
              : bVertex.type === 'transform'
                ? {
                    field: 'transformBusyRatio',
                    label: t('detail.observability.transformBusyRatio')
                  }
                : { field: 'sinkBusyRatio', label: t('detail.observability.sinkBusyRatio') }
          candidates.push({
            id: vertexSeriesId(bVertex.vertexId, field.field),
            name: `${shortOperatorLabel(bVertex.vertexName)} · ${field.label}`,
            kind: 'vertex',
            targetId: bVertex.vertexId,
            field: field.field
          })
        }
      }
      let hitLimit = false
      candidates.forEach((pin) => {
        if (pinStore.pin(pin) === 'limit') {
          hitLimit = true
        }
      })
      if (hitLimit) {
        message.warning(t('detail.liveMetrics.pinLimit', { limit: LIVE_METRICS_PIN_LIMIT }))
      }
    }

    const onInspectDiagnosis = () => {
      const diag = focusedDiagnosis.value
      const targetId = diag?.bottleneckVertexId ?? focusedSourceReading.value?.vertexId
      if (targetId === undefined || targetId === null) return
      const targetVertex = job.jobDag?.vertexInfoMap?.find((v) => v.vertexId === targetId)
      if (targetVertex) {
        onFocus(targetVertex)
      }
    }

    const formatRatioPct = (ratio: number | null) =>
      ratio === null || !Number.isFinite(ratio) ? '—' : `${Math.round(ratio * 100)}%`

    const renderSourceLagStrip = () => {
      const readings = sourceLagReadings.value
      const focused = focusedSourceReading.value
      const diag = focusedDiagnosis.value
      if (!readings.length || !focused || !diag) return null

      const bottleneckVertex =
        diag.bottleneckVertexId !== null
          ? job.jobDag?.vertexInfoMap?.find((v) => v.vertexId === diag.bottleneckVertexId)
          : undefined
      const bottleneckLabel = bottleneckVertex
        ? shortOperatorLabel(bottleneckVertex.vertexName)
        : ''

      let badgeType: 'error' | 'warning' | 'success' | 'default' = 'default'
      let badgeLabel = t('detail.sourceLag.diagnosis.undetermined')
      let summaryText = ''

      if (diag.kind === 'downstream_bottleneck') {
        badgeType = 'error'
        badgeLabel = diag.isSharedBottleneck
          ? t('detail.sourceLag.diagnosis.sharedBottleneck')
          : t('detail.sourceLag.diagnosis.downstreamBottleneck')
        summaryText = t(
          diag.isSharedBottleneck
            ? 'detail.sourceLag.diagnosis.sharedSummary'
            : 'detail.sourceLag.diagnosis.downstreamSummary',
          {
            vertex: bottleneckLabel,
            wait: formatRatioPct(diag.maxWaitRatio),
            fill: formatRatioPct(diag.maxQueueFillRatio),
            busy: formatRatioPct(diag.bottleneckBusyRatio)
          }
        )
      } else if (diag.kind === 'source_fetch_lag') {
        badgeType = 'error'
        badgeLabel = t('detail.sourceLag.diagnosis.sourceFetchLag')
        summaryText = t('detail.sourceLag.diagnosis.sourceFetchSummary', {
          fetchLag: formatLagValue(focused.fetchDelayValue, 's'),
          wait: formatRatioPct(diag.maxWaitRatio),
          fill: formatRatioPct(diag.maxQueueFillRatio)
        })
      } else if (diag.kind === 'healthy') {
        badgeType = 'success'
        badgeLabel = t('detail.sourceLag.diagnosis.healthy')
        summaryText = t('detail.sourceLag.diagnosis.healthySummary', {
          lag: formatLagValue(focused.value, focused.unit)
        })
      } else if (diag.kind === 'stale_or_missing') {
        badgeType = 'warning'
        badgeLabel = t('detail.sourceLag.diagnosis.staleOrMissing')
        summaryText = t('detail.sourceLag.diagnosis.staleSummary')
      } else {
        badgeType = 'warning'
        badgeLabel = t('detail.sourceLag.diagnosis.undetermined')
        summaryText = diag.pressureMissingOrStale
          ? t('detail.sourceLag.diagnosis.undeterminedPressureMissing', {
              lag: formatLagValue(focused.value, focused.unit)
            })
          : t('detail.sourceLag.diagnosis.undeterminedNoFetch', {
              lag: formatLagValue(focused.value, focused.unit),
              wait: formatRatioPct(diag.maxWaitRatio),
              fill: formatRatioPct(diag.maxQueueFillRatio)
            })
      }

      const pathText = (focusedDownstreamPath.value?.orderedVertexIds || [])
        .map((id) => shortOperatorLabel(vertexNameById.value[id] || String(id)))
        .join(' → ')

      return (
        <div class="source-lag-strip" data-testid="source-lag-strip">
          <div class="source-lag-sources border border-gray-100 rounded-lg bg-gray-50">
            <div class="source-lag-head">
              <div class="font-semibold text-sm">{t('detail.sourceLag.sectionTitle')}</div>
              <div class="source-lag-head-right">
                <span class="text-xs text-gray-500">{t('detail.sourceLag.sectionHint')}</span>
                {readings.length > 1 && pathFocusActive.value ? (
                  <NButton
                    size="tiny"
                    tertiary
                    onClick={() => {
                      pathFocusActive.value = false
                    }}
                  >
                    {t('detail.sourceLag.showAllPaths')}
                  </NButton>
                ) : null}
              </div>
            </div>
            <div class="source-lag-cards">
              {readings.map((reading) => {
                const selected = focused.vertexId === reading.vertexId && pathFocusActive.value
                const trend = computeSessionLagTrend(sessionLagHistory.value[reading.vertexId])
                const metricTitle =
                  reading.metricKey === 'partition_offset_lag'
                    ? t('detail.sourceLag.metricOffsetLag')
                    : t('detail.sourceLag.metricEventToEmit')
                const freshnessTag =
                  reading.freshness === 'fresh' ? (
                    reading.value === 0 ? (
                      <NTag size="small" bordered={false} type="success">
                        {t('detail.sourceLag.measuredZero')}
                      </NTag>
                    ) : (
                      <NTag size="small" bordered={false} type="default">
                        {t('detail.sourceLag.fresh')}
                      </NTag>
                    )
                  ) : (
                    <NTag size="small" bordered={false} type="warning">
                      {reading.freshness === 'stale'
                        ? t('detail.sourceLag.stale')
                        : t('detail.sourceLag.unavailable')}
                    </NTag>
                  )
                const displayValue =
                  reading.freshness === 'fresh' ? formatLagValue(reading.value, reading.unit) : '—'
                const trendText =
                  trend.delta === null
                    ? t('detail.sourceLag.waitingTrend')
                    : `${t('detail.sourceLag.sessionTrend')}: ${trend.delta > 0 ? '↑ +' : trend.delta < 0 ? '↓ ' : '→ '}${formatLagValue(Math.abs(trend.delta), reading.unit)}`
                return (
                  <button
                    key={reading.vertexId}
                    type="button"
                    class={`source-lag-card ${selected ? 'is-selected' : ''}`}
                    data-source-vertex-id={reading.vertexId}
                    onClick={() => onSelectSourceLag(reading)}
                  >
                    <div class="source-lag-card-top">
                      <span class="source-lag-card-name" title={reading.vertexName}>
                        {reading.shortName}
                      </span>
                      {freshnessTag}
                    </div>
                    <div class="source-lag-card-metric">{metricTitle}</div>
                    <div
                      class={`source-lag-card-value ${
                        reading.freshness !== 'fresh'
                          ? 'is-muted'
                          : (reading.value ?? 0) === 0
                            ? 'is-healthy'
                            : 'is-alert'
                      }`}
                    >
                      {displayValue}
                    </div>
                    <div class="source-lag-card-foot">
                      <span>{trendText}</span>
                      <span>
                        {t('detail.sourceLag.sampledAt', {
                          time: formatSampleClock(reading.sampleTimeMs)
                        })}
                      </span>
                    </div>
                  </button>
                )
              })}
            </div>
          </div>

          <div
            class={`source-lag-diagnosis border border-gray-100 rounded-lg bg-white tone-${badgeType}`}
            data-testid="source-lag-diagnosis"
            data-diagnosis-kind={diag.kind}
          >
            <div class="source-lag-diagnosis-top">
              <NSpace size="small" align="center">
                <NTag size="small" bordered={false} type={badgeType}>
                  {badgeLabel}
                </NTag>
                {diag.isSharedBottleneck ? (
                  <NTag size="small" bordered={false} type="info">
                    {t('detail.sourceLag.sharedPressure')}
                  </NTag>
                ) : null}
              </NSpace>
              <span class="text-xs text-gray-500">{pathText}</span>
            </div>
            <div class="source-lag-diagnosis-summary text-sm">{summaryText}</div>
            <div class="source-lag-diagnosis-actions">
              <NSpace size="small">
                <NButton size="tiny" secondary type="primary" onClick={onPinFocusedPath}>
                  {t('detail.sourceLag.pinPathMetrics')}
                </NButton>
                <NButton size="tiny" type="primary" onClick={onInspectDiagnosis}>
                  {t('detail.sourceLag.inspectDetails')}
                </NButton>
              </NSpace>
            </div>
          </div>
        </div>
      )
    }

    const hasPinnedMetrics = computed(() => pinStore.pins.length > 0)

    const drawerVertexChartSeries = computed(() => {
      const vertex = job.jobDag?.vertexInfoMap?.find((v) => v.vertexId === focusedId.value)
      if (!vertex) return []
      const points =
        realtimeVertices.value?.vertices?.find((v) => v.vertexId === vertex.vertexId)?.points || []
      const realtimeSeries = vertexPinFields(vertex.type, t).map((field) => {
        return buildSeriesFromVertexPoints(
          vertex.vertexId,
          vertex.vertexName,
          field,
          points,
          realtimeSeriesLimit.value
        )
      })
      const lagReading = sourceLagReadings.value.find((r) => r.vertexId === vertex.vertexId)
      if (!lagReading) return realtimeSeries
      const history = sessionLagHistory.value[vertex.vertexId]
      const lagSeries = [
        buildSessionLagSeries(
          lagReading,
          lagReading.unit === 'offsets' ? 'offsetLag' : 'eventToEmitDelay',
          lagReading.unit === 'offsets'
            ? t('detail.sourceLag.metricOffsetLag')
            : t('detail.sourceLag.metricEventToEmit'),
          history
        )
      ]
      if (lagReading.fetchDelaySupported && lagReading.unit === 's') {
        lagSeries.push(
          buildSessionLagSeries(
            lagReading,
            'eventToFetchDelay',
            t('detail.sourceLag.metricEventToFetch'),
            history
          )
        )
      }
      return [...lagSeries, ...realtimeSeries]
    })

    const drawerEdgeChartSeries = computed(() => {
      const edge = focusedEdge.value
      if (!edge) return []
      const input = job.jobDag?.vertexInfoMap?.find((v) => v.vertexId === edge.inputVertexId)
      const target = job.jobDag?.vertexInfoMap?.find((v) => v.vertexId === edge.targetVertexId)
      const label = `${shortOperatorLabel(input?.vertexName || String(edge.inputVertexId))} → ${shortOperatorLabel(target?.vertexName || String(edge.targetVertexId))}`
      const points =
        realtimeEdges.value?.edges?.find(
          (e) => (e.targetVertexId ?? decodeTargetVertexId(e.queueId)) === edge.targetVertexId
        )?.points || []
      return edgePinFields(t).map((field) => {
        return buildSeriesFromEdgePoints(
          edge.targetVertexId,
          label,
          field,
          points,
          realtimeSeriesLimit.value
        )
      })
    })

    const onTogglePin = (ref: PinnedMetricRef) => {
      const result = pinStore.toggle(ref)
      if (result === 'limit') {
        message.warning(t('detail.liveMetrics.pinLimit', { limit: LIVE_METRICS_PIN_LIMIT }))
      }
    }

    const renderPinControls = (
      kind: 'vertex' | 'edge',
      targetId: number,
      baseName: string,
      fields: ReturnType<typeof vertexPinFields>
    ) => {
      const lagReading =
        kind === 'vertex' ? sourceLagReadings.value.find((r) => r.vertexId === targetId) : undefined
      const lagButtons = lagReading
        ? [
            {
              field: (lagReading.unit === 'offsets' ? 'offsetLag' : 'eventToEmitDelay') as
                | 'eventToEmitDelay'
                | 'offsetLag',
              label:
                lagReading.unit === 'offsets'
                  ? t('detail.sourceLag.metricOffsetLag')
                  : t('detail.sourceLag.metricEventToEmit')
            },
            ...(lagReading.fetchDelaySupported && lagReading.unit === 's'
              ? [
                  {
                    field: 'eventToFetchDelay' as const,
                    label: t('detail.sourceLag.metricEventToFetch')
                  }
                ]
              : [])
          ]
        : []

      return (
        <NSpace class="mb-3" size="small" wrap>
          {lagButtons.map((item) => {
            const id = sourceLagSeriesId(targetId, item.field)
            const pinned = pinStore.isPinned(id)
            return (
              <NButton
                key={id}
                size="tiny"
                type={pinned ? 'primary' : 'default'}
                secondary={!pinned}
                onClick={() =>
                  onTogglePin({
                    id,
                    name: `${lagReading!.shortName} · ${item.label}`,
                    kind: 'source_lag',
                    targetId,
                    field: item.field
                  })
                }
              >
                {pinned ? t('detail.liveMetrics.unpin') : t('detail.liveMetrics.pin')} ·{' '}
                {item.label}
              </NButton>
            )
          })}
          {fields.map((field) => {
            const id =
              kind === 'vertex'
                ? vertexSeriesId(targetId, field.field)
                : edgeSeriesId(targetId, field.field)
            const pinned = pinStore.isPinned(id)
            return (
              <NButton
                key={id}
                size="tiny"
                type={pinned ? 'primary' : 'default'}
                secondary={!pinned}
                onClick={() =>
                  onTogglePin({
                    id,
                    name: `${shortOperatorLabel(baseName)} · ${field.label}`,
                    kind,
                    targetId,
                    field: field.field
                  })
                }
              >
                {pinned ? t('detail.liveMetrics.unpin') : t('detail.liveMetrics.pin')} ·{' '}
                {field.label}
              </NButton>
            )
          })}
        </NSpace>
      )
    }

    const focusedVertex = computed(() => {
      const vertex = job.jobDag?.vertexInfoMap?.find((v) => v.vertexId === focusedId.value)
      const metrics = {} as any
      if (vertex?.type === 'source') {
        Object.assign(
          metrics,
          collectVertexMetrics(
            'TableSourceReceivedBytes',
            job.metrics?.TableSourceReceivedBytes,
            vertex
          ),
          collectVertexMetrics(
            'TableSourceReceivedCount',
            job.metrics?.TableSourceReceivedCount,
            vertex
          ),
          collectVertexMetrics(
            'TableSourceReceivedQPS',
            job.metrics?.TableSourceReceivedQPS,
            vertex
          ),
          collectVertexMetrics(
            'TableSourceReceivedBytesPerSeconds',
            job.metrics?.TableSourceReceivedBytesPerSeconds,
            vertex
          )
        )
        const vertexId = extractVertexIdentifier(vertex.vertexName)
        if (vertexId) {
          if (job.metrics?.FlushSignalTotalPerVertex?.[vertexId]) {
            metrics[`FlushSignalTotal.${vertexId}`] =
              job.metrics.FlushSignalTotalPerVertex[vertexId]
          }
          if (job.metrics?.FlushSignalQueueSuccessTotalPerVertex?.[vertexId]) {
            metrics[`FlushSignalQueueSuccess.${vertexId}`] =
              job.metrics.FlushSignalQueueSuccessTotalPerVertex[vertexId]
          }
          if (job.metrics?.FlushSignalQueueFailureTotalPerVertex?.[vertexId]) {
            metrics[`FlushSignalQueueFailure.${vertexId}`] =
              job.metrics.FlushSignalQueueFailureTotalPerVertex[vertexId]
          }
        }
        const lagReading = sourceLagReadings.value.find((r) => r.vertexId === vertex.vertexId)
        if (lagReading) {
          metrics['sourceLag.metric'] =
            lagReading.metricKey === 'partition_offset_lag'
              ? t('detail.sourceLag.metricOffsetLag')
              : t('detail.sourceLag.metricEventToEmit')
          metrics['sourceLag.value'] =
            lagReading.freshness === 'fresh'
              ? formatLagValue(lagReading.value, lagReading.unit)
              : '—'
          metrics['sourceLag.unit'] = lagReading.unit
          metrics['sourceLag.freshness'] = lagReading.freshness
          metrics['sourceLag.sampleTime'] = formatSampleClock(lagReading.sampleTimeMs)
          if (lagReading.unit === 's') {
            metrics['sourceLag.eventToFetchDelay'] = !lagReading.fetchDelaySupported
              ? t('detail.sourceLag.unsupported')
              : lagReading.fetchDelayFreshness === 'fresh'
                ? formatLagValue(lagReading.fetchDelayValue, 's')
                : '—'
          }
          if (lagReading.syncPhase) {
            metrics['sourceLag.syncPhase'] = lagReading.syncPhase
          }
          if (lagReading.nativePosition) {
            metrics['sourceLag.nativePosition'] = lagReading.nativePosition
          }
        }
      }
      if (vertex?.type === 'sink') {
        Object.assign(
          metrics,
          collectVertexMetrics('TableSinkWriteBytes', job.metrics?.TableSinkWriteBytes, vertex),
          collectVertexMetrics('TableSinkWriteCount', job.metrics?.TableSinkWriteCount, vertex),
          collectVertexMetrics('TableSinkWriteQPS', job.metrics?.TableSinkWriteQPS, vertex),
          collectVertexMetrics(
            'TableSinkWriteBytesPerSeconds',
            job.metrics?.TableSinkWriteBytesPerSeconds,
            vertex
          )
        )
        const vertexId = extractVertexIdentifier(vertex.vertexName)
        if (vertexId) {
          if (job.metrics?.FlushSignalSinkSuccessTotalPerVertex?.[vertexId]) {
            metrics[`FlushSignalSinkSuccess.${vertexId}`] =
              job.metrics.FlushSignalSinkSuccessTotalPerVertex[vertexId]
          }
          if (job.metrics?.FlushSignalSinkFailureTotalPerVertex?.[vertexId]) {
            metrics[`FlushSignalSinkFailure.${vertexId}`] =
              job.metrics.FlushSignalSinkFailureTotalPerVertex[vertexId]
          }
        }
      }
      const realtime = realtimeVertexStats.value[focusedId.value]
      if (realtime) {
        if (vertex?.type === 'source') {
          metrics['observability.sourceReadRatio'] = realtime.sourceReadRatio
          metrics['observability.sourceIdleRatio'] = realtime.sourceIdleRatio
        }
        if (vertex?.type === 'transform') {
          metrics['observability.transformBusyRatio'] = realtime.transformBusyRatio
          metrics['observability.transformProcessMsPerRecord'] =
            realtime.transformProcessNsPerRecord / 1_000_000
          metrics['observability.transformRecordsIn'] = realtime.transformRecordsIn
          metrics['observability.transformRecordsOut'] = realtime.transformRecordsOut
        }
        if (vertex?.type === 'sink') {
          metrics['observability.sinkBusyRatio'] = realtime.sinkBusyRatio
          metrics['observability.sinkWriteMsPerRecord'] = realtime.sinkWriteNsPerRecord / 1_000_000
          metrics['observability.sinkRecordsIn'] = realtime.sinkRecordsIn
        }
      }
      return Object.assign({}, vertex, metrics)
    })

    const focusedEdgeInfo = computed(() => {
      const edge = focusedEdge.value
      if (!edge) return undefined
      const input = job.jobDag?.vertexInfoMap?.find((v) => v.vertexId === edge.inputVertexId)
      const target = job.jobDag?.vertexInfoMap?.find((v) => v.vertexId === edge.targetVertexId)
      const m = edge.metrics || realtimeEdgeStats.value[edge.targetVertexId]
      return {
        'edge.id': edge.edgeId,
        'edge.pipelineId': edge.pipelineId,
        'edge.from': input?.vertexName || edge.inputVertexId,
        'edge.to': target?.vertexName || edge.targetVertexId,
        'edge.bpRatio': m?.bpRatio ?? 0,
        'edge.queueFillRatio': m?.queueFillRatio ?? 0,
        'edge.queueSize': m?.queueSize ?? 0,
        'edge.queueCapacity': m?.queueCapacity ?? 0,
        'edge.emitBlockedNs': m?.emitBlockedNs ?? 0
      }
    })
    const rowClassName = (row: Vertex) => {
      if (row.vertexId === focusedId.value) {
        return 'focused-row'
      }
      return ''
    }
    const rowProps = (row: Vertex) => {
      return { onClick: () => onFocus(row) }
    }

    const renderMissing = () => (
      <div class="job-detail-page w-full bg-white border border-gray-100 rounded-xl">
        <NResult
          status={missing.value ? '404' : 'error'}
          title={missing.value ? t('detail.notFound.title') : t('detail.loadError.title')}
          description={
            missing.value
              ? t('detail.notFound.description', { jobId })
              : t('detail.loadError.description', { jobId, error: loadError.value })
          }
        />
      </div>
    )

    const renderContent = () => (
      <div class="job-detail-page w-full bg-white border border-gray-100 rounded-xl">
        <div class="job-detail-title font-bold text-xl">
          <span>{job.jobName}</span>
          <NTag bordered={false} color={getColorFromStatus(job.jobStatus)}>
            {job.jobStatus}
          </NTag>
          {isRunningState(job.jobStatus) && lastSnapshotAt.value ? (
            <NTag bordered={false} type="default">
              {t('detail.sourceLag.liveSnapshot')} · {formatSampleClock(lastSnapshotAt.value)}
            </NTag>
          ) : null}
          {realtimeError.value ? (
            <span title={realtimeError.value}>
              <NTag bordered={false} type="warning">
                Realtime metrics unavailable
              </NTag>
            </span>
          ) : null}
        </div>
        <div class="job-detail-meta mt-3">
          <div class="job-detail-meta-item">
            <span>{t('detail.id')}:</span>
            <span class="font-bold">{job.jobId}</span>
          </div>
          <NDivider class="job-detail-meta-divider" vertical />
          <div class="job-detail-meta-item">
            <span>{t('detail.createTime')}:</span>
            <span class="font-bold">{job.createTime}</span>
          </div>
          <NDivider class="job-detail-meta-divider" vertical />
          <div class="job-detail-meta-item">
            <span>{t('detail.duration')}:</span>
            <span class="font-bold">{duration.value}</span>
          </div>
        </div>
        <div class="tab-wrap relative">
          <NTabs v-model:value={select.value} type="line" animated>
            <NTabPane name="Overview" tab={t('detail.tabs.overview')}>
              <div
                class={`job-detail-overview ${
                  hasPinnedMetrics.value ? 'has-pinned-metrics' : 'has-no-pinned-metrics'
                } ${sourceLagReadings.value.length ? 'has-source-lag' : ''}`}
              >
                {renderSourceLagStrip()}
                <DAG
                  job={job}
                  focusedId={focusedId.value}
                  onNodeClick={onFocus}
                  onEdgeClick={onEdgeFocus}
                  realtimeEdgeStats={realtimeEdgeStats.value}
                  realtimeVertexStats={realtimeVertexStats.value}
                  realtimeTick={realtimeTick.value}
                  focusedPathVertexIds={dagFocusedPathVertexIds.value}
                  bottleneckVertexId={focusedDiagnosis.value?.bottleneckVertexId ?? null}
                  sharedVertexIds={dagSharedVertexIds.value}
                  sourceLagBadges={dagSourceLagBadges.value}
                />
                <div class="job-detail-pinned-metrics border border-gray-100 rounded-lg px-3 pt-2 pb-2 bg-gray-50">
                  <div class="live-metrics-header flex items-baseline justify-between mb-2">
                    <div class="font-semibold text-base">{t('detail.liveMetrics.pinnedTitle')}</div>
                    <div class="text-xs text-gray-500">
                      {t('detail.liveMetrics.pinnedHint', { limit: LIVE_METRICS_PIN_LIMIT })}
                      {pinStore.pins.length
                        ? ` · ${pinStore.pins.length}/${LIVE_METRICS_PIN_LIMIT}`
                        : ''}
                    </div>
                  </div>
                  {pinStore.pins.length ? (
                    <NSpace class="mb-2" size="small" wrap>
                      {pinStore.pins.map((p) => (
                        <NTag key={p.id} closable type="info" onClose={() => pinStore.unpin(p.id)}>
                          {p.name}
                        </NTag>
                      ))}
                    </NSpace>
                  ) : null}
                  <LiveMetricsBoard
                    series={pinnedSeries.value}
                    windowMs={effectiveRealtimeWindowMs(realtimeWindowMs)}
                    emptyText={
                      pinStore.pins.length
                        ? t('detail.liveMetrics.chartEmpty')
                        : t('detail.liveMetrics.emptyPinned')
                    }
                    height="100%"
                    layout="row"
                    unitTitles={unitTitles.value}
                  />
                </div>
                <div class="job-detail-table">
                  <NDataTable
                    columns={columns}
                    data={tableData.value}
                    pagination={false}
                    scrollX={1200}
                    bordered
                    rowClassName={rowClassName}
                    rowProps={rowProps}
                  />
                </div>
              </div>
            </NTabPane>
            <NTabPane name="Exception" tab={t('detail.tabs.exception')}>
              <pre style="white-space: pre-wrap; word-wrap: break-word; background-color: #f5f5f5; padding: 12px; border-radius: 4px; overflow: auto; max-height: 600px; font-family: monospace; line-height: 1.5;">
                {job.errorMsg}
              </pre>
            </NTabPane>
            <NTabPane name="Configuration" tab={t('detail.tabs.configuration')}>
              <Configuration data={job.envOptions || job.jobDag.envOptions}></Configuration>
            </NTabPane>
            <NTabPane name="Checkpoints" tab={t('detail.tabs.checkpoints')}>
              <Checkpoints jobId={job.jobId} jobStatus={job.jobStatus}></Checkpoints>
            </NTabPane>
            <NTabPane name="Log" tab={t('detail.tabs.log')}>
              <JobLog jobId={job.jobId}></JobLog>
            </NTabPane>
          </NTabs>
          <NDrawer
            class="job-detail-drawer"
            show={select.value === 'Overview' && drawerShow.value}
            showMask={false}
            width={'min(760px, max(520px, 60%))'}
            to=".tab-wrap"
            style="top:42px"
            closeOnEsc={false}
            mask-closable={false}
            onUpdateShow={onDrawerClose}
          >
            {focusedEdge.value ? (
              <NDrawerContent title={focusedEdgeInfo.value?.['edge.id']} closable>
                <Configuration data={focusedEdgeInfo.value}></Configuration>
                <NDivider />
                {renderPinControls(
                  'edge',
                  focusedEdge.value.targetVertexId,
                  `${shortOperatorLabel(String(focusedEdgeInfo.value?.['edge.from']))} → ${shortOperatorLabel(String(focusedEdgeInfo.value?.['edge.to']))}`,
                  edgePinFields(t)
                )}
                <LiveMetricsBoard
                  series={drawerEdgeChartSeries.value}
                  windowMs={effectiveRealtimeWindowMs(realtimeWindowMs)}
                  emptyText={t('detail.liveMetrics.chartEmpty')}
                  height={180}
                  unitTitles={unitTitles.value}
                />
              </NDrawerContent>
            ) : (
              <NDrawerContent title={focusedVertex.value?.vertexName} closable>
                <Configuration data={focusedVertex.value}></Configuration>
                <NDivider />
                {renderPinControls(
                  'vertex',
                  focusedId.value,
                  focusedVertex.value?.vertexName || String(focusedId.value),
                  vertexPinFields((focusedVertex.value as any)?.type, t)
                )}
                <LiveMetricsBoard
                  series={drawerVertexChartSeries.value}
                  windowMs={effectiveRealtimeWindowMs(realtimeWindowMs)}
                  emptyText={t('detail.liveMetrics.chartEmpty')}
                  height={180}
                  unitTitles={unitTitles.value}
                />
              </NDrawerContent>
            )}
          </NDrawer>
        </div>
      </div>
    )

    return () => (missing.value || loadError.value ? renderMissing() : renderContent())
  }
})
