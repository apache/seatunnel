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

import { defineComponent, onMounted, ref } from 'vue'
import { NAlert, NButton, NDataTable, NSpace, NTag, type DataTableColumns } from 'naive-ui'
import { useI18n } from 'vue-i18n'
import { useRouter } from 'vue-router'
import { JobsService } from '@/service/job'
import type {
  CheckpointHistoryRecord,
  CheckpointInfo,
  CheckpointOverview,
  CheckpointPipeline,
  RestoreMode
} from '@/service/job/types'

export default defineComponent({
  props: {
    jobId: {
      type: String,
      required: true
    },
    jobStatus: {
      type: String,
      default: ''
    }
  },
  setup(props) {
    const { t } = useI18n()
    const router = useRouter()
    const overview = ref<CheckpointOverview | null>(null)
    const history = ref<CheckpointHistoryRecord[]>([])
    const loading = ref(false)
    const error = ref('')

    const hasCheckpointInfo = (
      checkpoint?: Partial<CheckpointInfo> | null
    ): checkpoint is CheckpointInfo =>
      typeof checkpoint?.checkpointId === 'number' && Number.isFinite(checkpoint.checkpointId)

    const checkpointLabel = (checkpoint?: Partial<CheckpointInfo> | null) => {
      if (!hasCheckpointInfo(checkpoint)) {
        return '-'
      }
      return `${checkpoint.checkpointType || '-'} #${checkpoint.checkpointId}`
    }

    const refresh = async () => {
      loading.value = true
      error.value = ''
      try {
        const [overviewResponse, historyResponse] = await Promise.all([
          JobsService.getCheckpointOverview(props.jobId),
          JobsService.getCheckpointHistory(props.jobId, { limit: 50 })
        ])
        overview.value = overviewResponse
        history.value = historyResponse || []
      } catch (e) {
        error.value = t('detail.checkpoints.loadFailed')
      } finally {
        loading.value = false
      }
    }

    onMounted(refresh)

    const isCheckpointRestorable = (checkpoint?: Partial<CheckpointInfo> | null) =>
      hasCheckpointInfo(checkpoint) &&
      (checkpoint.checkpointType === 'checkpoint' ||
        checkpoint.checkpointType === 'completed-point')

    const isSavepointRestorable = (checkpoint?: Partial<CheckpointInfo> | null) =>
      hasCheckpointInfo(checkpoint) &&
      (!checkpoint.checkpointType || checkpoint.checkpointType === 'savepoint')

    // A job-wide restore requires eligible state for every pipeline, not just one.
    const canRestore = (mode: RestoreMode) => {
      const pipelines = overview.value?.pipelines || []
      return (
        pipelines.length > 0 &&
        pipelines.every((pipeline) =>
          mode === 'CHECKPOINT'
            ? isCheckpointRestorable(pipeline.latestCompleted)
            : isSavepointRestorable(pipeline.latestSavepoint)
        )
      )
    }

    const isTerminalState = () =>
      ['FINISHED', 'FAILED', 'CANCELED', 'SAVEPOINT_DONE'].includes(props.jobStatus)

    const restoreLatestState = (restoreMode: RestoreMode) => {
      if (!isTerminalState()) return
      router.push({
        name: 'jobs',
        query: {
          restoreMode,
          restoreSourceJobId: props.jobId
        }
      })
    }

    const pipelineColumns: DataTableColumns<CheckpointPipeline> = [
      { title: t('detail.checkpoints.pipeline'), key: 'pipelineId' },
      {
        title: t('detail.checkpoints.triggered'),
        key: 'triggered',
        render: (row) => row.counts?.triggered ?? 0
      },
      {
        title: t('detail.checkpoints.completed'),
        key: 'completed',
        render: (row) => row.counts?.completed ?? 0
      },
      {
        title: t('detail.checkpoints.failed'),
        key: 'failed',
        render: (row) => row.counts?.failed ?? 0
      },
      {
        title: t('detail.checkpoints.inProgress'),
        key: 'inProgress',
        render: (row) => row.counts?.inProgress ?? 0
      },
      {
        title: t('detail.checkpoints.restored'),
        key: 'restored',
        render: (row) => row.counts?.restored ?? 0
      },
      {
        title: t('detail.checkpoints.latestCompleted'),
        key: 'latestCompleted',
        render: (row) => checkpointLabel(row.latestCompleted)
      },
      {
        title: t('detail.checkpoints.latestSavepoint'),
        key: 'latestSavepoint',
        render: (row) => checkpointLabel(row.latestSavepoint)
      }
    ]

    const historyColumns: DataTableColumns<CheckpointHistoryRecord> = [
      { title: t('detail.checkpoints.pipeline'), key: 'pipelineId' },
      {
        title: t('detail.checkpoints.checkpoint'),
        key: 'checkpoint',
        render: (row) => checkpointLabel(row.checkpoint)
      },
      {
        title: t('detail.checkpoints.status'),
        key: 'status',
        render: (row) => <NTag bordered={false}>{row.checkpoint?.status || '-'}</NTag>
      },
      {
        title: t('detail.checkpoints.duration'),
        key: 'durationMillis',
        render: (row) => row.checkpoint?.durationMillis ?? '-'
      },
      {
        title: t('detail.checkpoints.stateSize'),
        key: 'stateSize',
        render: (row) => row.checkpoint?.stateSize ?? '-'
      },
      {
        title: t('detail.checkpoints.failureReason'),
        key: 'failureReason',
        render: (row) => row.checkpoint?.failureReason || '-'
      }
    ]

    return () => (
      <NSpace vertical size="large">
        <NSpace justify="space-between" align="center">
          <span>
            {overview.value?.updatedAt
              ? t('detail.checkpoints.updatedAt', { time: overview.value.updatedAt })
              : t('detail.checkpoints.noSnapshot')}
          </span>
          <NButton loading={loading.value} onClick={refresh}>
            {t('detail.checkpoints.refresh')}
          </NButton>
        </NSpace>
        {(canRestore('CHECKPOINT') || canRestore('SAVEPOINT')) && (
          <NSpace vertical>
            {props.jobStatus && !isTerminalState() && (
              <NAlert type="info">{t('detail.checkpoints.stopBeforeRestore')}</NAlert>
            )}
            <NSpace justify="end">
              {canRestore('CHECKPOINT') && (
                <NButton
                  size="small"
                  tertiary
                  type="primary"
                  disabled={!isTerminalState()}
                  onClick={() => restoreLatestState('CHECKPOINT')}
                >
                  {t('detail.checkpoints.restoreFromCheckpoint')}
                </NButton>
              )}
              {canRestore('SAVEPOINT') && (
                <NButton
                  size="small"
                  tertiary
                  type="primary"
                  disabled={!isTerminalState()}
                  onClick={() => restoreLatestState('SAVEPOINT')}
                >
                  {t('detail.checkpoints.restoreFromSavepoint')}
                </NButton>
              )}
            </NSpace>
          </NSpace>
        )}
        {error.value && <NAlert type="error">{error.value}</NAlert>}
        <NDataTable
          columns={pipelineColumns}
          data={overview.value?.pipelines || []}
          loading={loading.value}
          pagination={false}
          bordered={false}
        />
        <NDataTable
          columns={historyColumns}
          data={history.value}
          loading={loading.value}
          pagination={{ pageSize: 10 }}
          bordered={false}
        />
      </NSpace>
    )
  }
})
