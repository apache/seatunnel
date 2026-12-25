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

import { computed, defineComponent, onBeforeUnmount, onMounted, ref, watch } from 'vue'
import {
  AddOutline,
  ChevronDownOutline,
  ChevronUpOutline,
  RefreshOutline,
  SearchOutline,
  SwapVerticalOutline,
  TrashOutline
} from '@vicons/ionicons5'
import {
  NAlert,
  NButton,
  NCheckbox,
  NDataTable,
  NDescriptions,
  NDescriptionsItem,
  NDrawer,
  NDrawerContent,
  NIcon,
  NInput,
  NLayout,
  NLayoutContent,
  NPopconfirm,
  NRadioButton,
  NRadioGroup,
  NSpace,
  NTag,
  useThemeVars
} from 'naive-ui'
import type { DataTableColumns } from 'naive-ui'
import { useI18n } from 'vue-i18n'
import { useRoute, useRouter } from 'vue-router'
import { managerService } from '@/service/manager'
import type { Monitor, WorkerResource, WorkerResourceSnapshot } from '@/service/manager/types'
import { isRequestOutcomeUnknown } from '@/service/service'
import {
  bytesValue,
  hasHealthSample,
  isMaster,
  joinResources,
  matchesRole,
  numberValue,
  numericMetric,
  ratioValue
} from './resources'
import type { NodeMetric, NodeResources, NodeRole } from './resources'

export default defineComponent({
  setup() {
    const { t, locale } = useI18n()
    const themeVars = useThemeVars()
    const secondaryText = computed(() => ({ color: themeVars.value.textColor2 }))
    const route = useRoute()
    const router = useRouter()
    const role = computed<NodeRole>(() => {
      const value = route.query.role
      return value === 'worker' || value === 'master' ? value : 'all'
    })
    const reportedOnly = computed(() => role.value === 'all' && route.query.health === 'reported')
    const setView = (nextRole: NodeRole, onlyReported = false) =>
      router.replace({
        query: {
          ...route.query,
          role: nextRole === 'all' ? undefined : nextRole,
          health: onlyReported ? 'reported' : undefined
        }
      })
    const search = ref('')
    const page = ref(1)
    const sort = ref<{ key: NodeMetric; descending: boolean }>()
    const rows = ref<NodeResources[]>([])
    const loading = ref(false)
    const monitorUnavailable = ref(false)
    const resourceUnavailable = ref(false)
    const collectedAt = ref<number>()
    const refreshedAt = ref<number>()
    // Legacy manager bookmarks redirect to a role-specific view. Keep their polling default.
    const autoRefresh = ref(role.value !== 'all')
    const selectedAddress = ref<string>()
    const selected = computed(() => rows.value.find((row) => row.address === selectedAddress.value))
    const canEdit = (row?: NodeResources) =>
      !!(
        row?.resource &&
        row.monitor?.localMember === true &&
        row.monitor.uuid &&
        hasHealthSample(row)
      )
    const filtered = computed(() => {
      const needle = search.value.trim().toLowerCase()
      const result = rows.value.filter((row) => {
        if (!matchesRole(row, role.value)) return false
        if (reportedOnly.value && !hasHealthSample(row)) return false
        if (!needle || row.address.toLowerCase().includes(needle)) return true
        return [row.monitor?.tags, row.resource?.tags].some((tags) =>
          Object.entries(tags ?? {}).some(([key, value]) =>
            `${key}=${value}`.toLowerCase().includes(needle)
          )
        )
      })
      const order = sort.value
      if (order) {
        result.sort((a, b) => {
          const left = numericMetric(a, order.key)
          const right = numericMetric(b, order.key)
          if (left === undefined) return right === undefined ? 0 : 1
          if (right === undefined) return -1
          return order.descending ? right - left : left - right
        })
      }
      return result
    })
    watch([role, reportedOnly, search, sort], () => (page.value = 1))
    // Tag editor state. Only the member that serves the current REST request can be edited, so the
    // selection is keyed by member UUID and re-resolved after every refresh.
    const selectedMonitor = ref<Monitor | null>(null)
    let nextTagId = 0
    const tagRow = (originalKey?: string, value = '') => ({
      id: nextTagId++,
      originalKey,
      key: originalKey ?? '',
      value
    })
    const tagRows = ref<ReturnType<typeof tagRow>[]>([])
    const tagMessage = ref('')
    const tagError = ref('')
    const tagLoading = ref(false)
    // Single-line inputs strip line breaks. Never replace a map we cannot display faithfully.
    const tagEditBlocked = computed(() =>
      tagRows.value.some(({ key, value }) => /[\r\n]/.test(key) || /[\r\n]/.test(value))
    )
    let timer: ReturnType<typeof setTimeout> | undefined
    let generation = 0
    let refreshQueued = false
    let disposed = false
    const isHidden = () => document.visibilityState === 'hidden'
    const shouldPoll = () => autoRefresh.value && !selectedAddress.value
    const schedule = () => {
      clearTimeout(timer)
      if (!disposed && !isHidden() && !loading.value && shouldPoll()) {
        timer = setTimeout(refresh, 30_000)
      }
    }

    const refresh = async () => {
      if (disposed || isHidden() || loading.value) return
      clearTimeout(timer)
      refreshQueued = false
      loading.value = true
      const requestGeneration = generation
      try {
        const [monitorResult, resourceResult] = await Promise.allSettled([
          managerService.getMonitors(),
          managerService.getWorkerResources()
        ])
        if (!disposed && requestGeneration === generation) {
          const monitors: Monitor[] =
            monitorResult.status === 'fulfilled' && Array.isArray(monitorResult.value)
              ? monitorResult.value
              : []
          monitorUnavailable.value =
            monitorResult.status === 'rejected' || !Array.isArray(monitorResult.value)
          const snapshot: WorkerResourceSnapshot | undefined =
            resourceResult.status === 'fulfilled' ? resourceResult.value : undefined
          const available = snapshot?.available === true && Array.isArray(snapshot.workers)
          resourceUnavailable.value = !available
          // Replace, rather than retain, old resource values after failed refreshes.
          rows.value = joinResources(monitors, available ? snapshot!.workers : [])
          refreshedAt.value = Date.now()
          collectedAt.value =
            available && Number.isFinite(snapshot!.collectedAt) && snapshot!.collectedAt > 0
              ? snapshot!.collectedAt
              : undefined
          if (selectedAddress.value && !selected.value) closeDetails()
          if (
            selectedMonitor.value &&
            (!canEdit(selected.value) ||
              selected.value?.monitor?.uuid !== selectedMonitor.value.uuid)
          ) {
            selectedMonitor.value = null
          } else if (selectedMonitor.value) {
            selectedMonitor.value =
              monitors.find(
                (monitor) => monitor?.uuid && monitor.uuid === selectedMonitor.value?.uuid
              ) || null
          }
        }
      } finally {
        loading.value = false
        if (!disposed && !isHidden()) {
          if (
            refreshQueued ||
            (requestGeneration !== generation && (refreshedAt.value === undefined || shouldPoll()))
          )
            void refresh()
          else schedule()
        }
      }
    }

    const onVisibilityChange = () => {
      clearTimeout(timer)
      if (isHidden()) {
        // Discard the pending sample and refresh after it settles if visibility returns first.
        generation++
      } else if (refreshQueued || refreshedAt.value === undefined || shouldPoll()) {
        void refresh()
      }
    }
    watch([autoRefresh, selectedAddress], schedule)
    onMounted(() => {
      document.addEventListener('visibilitychange', onVisibilityChange)
      void refresh()
    })
    onBeforeUnmount(() => {
      disposed = true
      clearTimeout(timer)
      document.removeEventListener('visibilitychange', onVisibilityChange)
    })

    // The poll loop allows one request in flight at a time. If a poll is already running it may
    // have sampled the member before the update was applied, so discard it and poll again instead
    // of trusting the mutation response.
    const refreshAfterTagUpdate = async () => {
      if (loading.value || isHidden()) {
        generation++
        refreshQueued = true
        return
      }
      await refresh()
    }

    const updateTags = async (clear = false) => {
      if (tagLoading.value) {
        return
      }
      tagMessage.value = ''
      tagError.value = ''
      if (
        !selectedMonitor.value?.uuid ||
        !canEdit(selected.value) ||
        selected.value?.monitor?.uuid !== selectedMonitor.value.uuid
      ) {
        tagError.value = t('managers.tagEditor.workerRequired')
        return
      }
      if (!clear && tagEditBlocked.value) {
        tagError.value = t('managers.tagEditor.unrepresentable')
        return
      }
      const tags = new Map<string, string>()
      if (!clear) {
        if (!tagRows.value.length) {
          tagError.value = t('managers.tagEditor.contentRequired')
          return
        }
        for (const row of tagRows.value) {
          // Only normalize new or renamed keys. Existing keys are exact scheduling identifiers.
          const unchanged = row.key === row.originalKey
          const key = unchanged ? row.key : row.key.trim()
          if (!unchanged && !key) {
            tagError.value = t('managers.tagEditor.invalid')
            return
          }
          if (tags.has(key)) {
            tagError.value = t('managers.tagEditor.duplicate')
            return
          }
          tags.set(key, row.value)
        }
      }

      tagLoading.value = true
      try {
        // Preserve literal keys such as "__proto__" without invoking a property setter.
        const replacement = Object.fromEntries(tags)
        await managerService.updateTags({
          uuid: selectedMonitor.value.uuid,
          tags: replacement
        })
        loadTagRows(replacement)
        tagMessage.value = t('managers.tagEditor.success')
        await refreshAfterTagUpdate()
      } catch (error) {
        tagError.value = isRequestOutcomeUnknown(error)
          ? t('managers.tagEditor.outcomeUnknown')
          : t('managers.tagEditor.failed')
      } finally {
        tagLoading.value = false
      }
    }

    const loadTagRows = (tags: Record<string, string>) => {
      const entries = Object.entries(tags)
      tagRows.value = entries.length
        ? entries.map(([key, value]) => tagRow(key, value))
        : [tagRow()]
    }

    const selectMonitor = (monitor: Monitor) => {
      selectedMonitor.value = monitor
      loadTagRows(monitor.tags ?? {})
      tagMessage.value = ''
      tagError.value = tagEditBlocked.value ? t('managers.tagEditor.unrepresentable') : ''
    }

    const closeDetails = () => {
      selectedAddress.value = undefined
      selectedMonitor.value = null
      tagRows.value = []
      tagMessage.value = ''
      tagError.value = ''
    }

    const formatTags = (tags?: Record<string, string>) => {
      const entries = Object.entries(tags || {})
      if (!entries.length) {
        return '—'
      }
      return entries.map(([key, value]) => `${key}=${value}`).join(', ')
    }

    const monitorValue = (
      row: NodeResources,
      field: Exclude<keyof Monitor, 'tags' | 'localMember'>
    ) => (hasHealthSample(row) ? row.monitor?.[field] : undefined) ?? '—'
    // Monitoring values are flat strings except the member tags, which are a structured map.
    const monitorFieldText = (field: string, value: unknown) =>
      field === 'tags' && value && typeof value === 'object'
        ? formatTags(value as Record<string, string>)
        : String(value ?? '—')
    const slots = (resource?: WorkerResource) => {
      if (typeof resource?.dynamicSlot !== 'boolean') return '—'
      if (resource.dynamicSlot) {
        return t('managers.dynamic_used', { used: numberValue(resource.usedSlots) })
      }
      return t('managers.fixed_slots', {
        used: numberValue(resource.usedSlots),
        total: numberValue(resource.totalSlots),
        free: numberValue(resource.freeSlots)
      })
    }
    const renderRoles = (row: NodeResources) => (
      <NSpace size={4}>
        {isMaster(row) && (
          <NTag size="small" type="info">
            {t('managers.master')}
          </NTag>
        )}
        {row.resource && <NTag size="small">{t('managers.worker')}</NTag>}
        {!isMaster(row) && !row.resource && <NTag size="small">{t('managers.unknownRole')}</NTag>}
      </NSpace>
    )
    const sortHeader = (key: NodeMetric) => () => {
      const active = sort.value?.key === key
      const descending = !active || sort.value?.descending === false
      return (
        <NButton
          text
          class="max-w-full text-left"
          aria-pressed={active}
          onClick={() => {
            sort.value = { key, descending }
          }}
        >
          <span class="whitespace-normal">{t(`managers.${key}`)}</span>
          <NIcon
            class="ml-1"
            component={
              active
                ? sort.value?.descending
                  ? ChevronDownOutline
                  : ChevronUpOutline
                : SwapVerticalOutline
            }
          />
        </NButton>
      )
    }
    const metric = (row: NodeResources, key: NodeMetric) => {
      const value = numericMetric(row, key)
      return value === undefined ? '—' : key === 'heap' || key === 'cpu' ? `${value}%` : value
    }
    const summary = computed(() => {
      let maxHeap: { row: NodeResources; value: number } | undefined
      let maxPending: { row: NodeResources; value: number } | undefined
      let reported = 0
      let leader: NodeResources | undefined
      let leaderCount = 0
      for (const row of rows.value) {
        if (!hasHealthSample(row)) continue
        reported++
        if (isMaster(row)) {
          leader = row
          leaderCount++
        }
        const heap = numericMetric(row, 'heap')
        if (heap !== undefined && (!maxHeap || heap > maxHeap.value)) maxHeap = { row, value: heap }
        const pending = numericMetric(row, 'pending')
        if (pending !== undefined && (!maxPending || pending > maxPending.value))
          maxPending = { row, value: pending }
      }
      return [
        { key: 'master', value: leaderCount === 1 ? leader?.address : undefined },
        {
          key: 'reporting',
          value:
            refreshedAt.value !== undefined && !monitorUnavailable.value
              ? `${reported} / ${rows.value.length}`
              : undefined
        },
        { key: 'mostHeap', value: maxHeap ? `${maxHeap.value}%` : undefined, node: maxHeap?.row },
        { key: 'mostPending', value: maxPending?.value, node: maxPending?.row }
      ]
    })
    const columns = computed<DataTableColumns<NodeResources>>(() => [
      {
        title: t('managers.address'),
        key: 'address',
        width: 168,
        render: (row) => (
          <>
            <NButton
              text
              type="primary"
              onClick={() => {
                selectedAddress.value = row.address
              }}
            >
              <span class="break-all text-left">{row.address}</span>
            </NButton>
            {row.monitor?.localMember && (
              <span class="block text-xs" style={secondaryText.value}>
                {t('managers.tagEditor.local')}
              </span>
            )}
          </>
        )
      },
      { title: t('managers.role'), key: 'role', width: 159, render: renderRoles },
      {
        title: t('managers.sample'),
        key: 'sample',
        width: 107,
        render: (row) => {
          const available = hasHealthSample(row)
          return (
            <NTag size="small" type={available ? 'success' : 'warning'}>
              {t(
                `managers.${available ? 'reported' : row.monitor?.error === 'timeout' ? 'timeout' : 'unavailable'}`
              )}
            </NTag>
          )
        }
      },
      { title: sortHeader('cpu'), key: 'cpu', width: 104, render: (row) => metric(row, 'cpu') },
      { title: sortHeader('heap'), key: 'heap', width: 111, render: (row) => metric(row, 'heap') },
      {
        title: t('managers.slots'),
        key: 'slots',
        width: 135,
        render: (row) => (
          <span class="block whitespace-normal break-words">{slots(row.resource)}</span>
        )
      },
      {
        title: sortHeader('pending'),
        key: 'pending',
        width: 117,
        render: (row) => metric(row, 'pending')
      },
      {
        title: sortHeader('queue'),
        key: 'queue',
        width: 159,
        render: (row) => metric(row, 'queue')
      },
      {
        title: t('managers.details'),
        key: 'details',
        width: 75,
        render: (row) => (
          <NButton
            size="small"
            onClick={() => {
              selectedAddress.value = row.address
            }}
          >
            {t('managers.details')}
          </NButton>
        )
      }
    ])
    const resourceDetails = (resource: WorkerResource) => [
      [t('managers.slots'), slots(resource)],
      [
        t('managers.cpu_resources'),
        `${numberValue(resource.availableCpuCores)} / ${numberValue(resource.totalCpuCores)}`
      ],
      [
        t('managers.heap_resources'),
        `${bytesValue(resource.availableHeapMemoryBytes)} / ${bytesValue(resource.totalHeapMemoryBytes)}`
      ],
      [t('managers.cpu_usage'), ratioValue(resource.cpuUsage)],
      [t('managers.memory_usage'), ratioValue(resource.memUsage)],
      [
        t('managers.running_jobs'),
        Array.isArray(resource.runningJobIds) ? String(resource.runningJobIds.length) : '—'
      ],
      [t('managers.tags'), resource.tags ? JSON.stringify(resource.tags) : '—']
    ]

    const tagEditor = () => (
      <div class="my-4">
        {tagMessage.value && (
          <NAlert class="mb-4" type="success" closable onClose={() => (tagMessage.value = '')}>
            {tagMessage.value}
          </NAlert>
        )}
        {tagError.value && (
          <NAlert class="mb-4" type="error" closable onClose={() => (tagError.value = '')}>
            {tagError.value}
          </NAlert>
        )}
        <NSpace vertical>
          {!tagEditBlocked.value && (
            <>
              {tagRows.value.map((row, index) => (
                <div key={row.id} class="mb-2 flex items-center gap-2">
                  {(['key', 'value'] as const).map((field) => (
                    <NInput
                      key={field}
                      class="min-w-0 flex-1"
                      value={row[field]}
                      disabled={tagLoading.value}
                      placeholder={t(`managers.tagEditor.${field}`)}
                      inputProps={{ 'aria-label': t(`managers.tagEditor.${field}`) }}
                      onUpdateValue={(value) => {
                        row[field] = value
                      }}
                    />
                  ))}
                  <span class="inline-flex" title={t('managers.tagEditor.remove')}>
                    <NButton
                      quaternary
                      circle
                      aria-label={t('managers.tagEditor.remove')}
                      disabled={tagLoading.value}
                      onClick={() => tagRows.value.splice(index, 1)}
                    >
                      {{ icon: () => <NIcon component={TrashOutline} /> }}
                    </NButton>
                  </span>
                </div>
              ))}
              <NButton
                dashed
                block
                disabled={tagLoading.value}
                onClick={() => tagRows.value.push(tagRow())}
              >
                {{
                  icon: () => <NIcon component={AddOutline} />,
                  default: () => t('managers.tagEditor.add')
                }}
              </NButton>
            </>
          )}
          <NSpace justify="end">
            <NPopconfirm
              positiveText={t('managers.tagEditor.confirm')}
              negativeText={t('managers.tagEditor.cancelConfirm')}
              onPositiveClick={() => updateTags(true)}
            >
              {{
                trigger: () => (
                  <NButton
                    loading={tagLoading.value}
                    disabled={!selectedMonitor.value || tagLoading.value}
                  >
                    {t('managers.tagEditor.clear')}
                  </NButton>
                ),
                default: () => t('managers.tagEditor.clearConfirmMessage')
              }}
            </NPopconfirm>
            <NPopconfirm
              positiveText={t('managers.tagEditor.confirm')}
              negativeText={t('managers.tagEditor.cancelConfirm')}
              onPositiveClick={() => updateTags()}
            >
              {{
                trigger: () => (
                  <NButton
                    type="primary"
                    loading={tagLoading.value}
                    disabled={
                      !selectedMonitor.value ||
                      !tagRows.value.length ||
                      tagEditBlocked.value ||
                      tagLoading.value
                    }
                  >
                    {t('managers.tagEditor.update')}
                  </NButton>
                ),
                default: () => t('managers.tagEditor.updateConfirmMessage')
              }}
            </NPopconfirm>
          </NSpace>
        </NSpace>
      </div>
    )

    return () => (
      <NLayout>
        <NLayoutContent>
          <NSpace justify="space-between" align="center" class="mb-5" style={{ gap: '12px' }}>
            <h1 class="text-2xl font-bold">{t('managers.managers')}</h1>
            <NSpace align="center">
              {refreshedAt.value !== undefined && (
                <span role="status" class="text-sm" style={secondaryText.value}>
                  {t('managers.lastRefresh')}:{' '}
                  {new Date(refreshedAt.value).toLocaleTimeString(locale.value.replace('_', '-'))}
                </span>
              )}
              <NCheckbox
                checked={autoRefresh.value}
                onUpdateChecked={(value) => {
                  autoRefresh.value = value
                }}
              >
                {t('managers.autoRefresh')}
              </NCheckbox>
              <NButton
                type="primary"
                loading={loading.value}
                disabled={loading.value}
                onClick={() => void refresh()}
              >
                {{
                  icon: () => <NIcon component={RefreshOutline} />,
                  default: () => t('managers.refresh')
                }}
              </NButton>
            </NSpace>
          </NSpace>
          <dl
            class="mb-4 grid grid-cols-2 gap-px overflow-hidden rounded-md border xl:grid-cols-4"
            style={{
              borderColor: themeVars.value.dividerColor,
              backgroundColor: themeVars.value.dividerColor
            }}
          >
            {summary.value.map(({ key, value, node }) => (
              <div key={key} class="min-w-0 bg-white p-3">
                <dt class="text-xs" style={secondaryText.value}>
                  {t(`managers.${key}`)}
                </dt>
                <dd
                  class={`break-all font-semibold tabular-nums ${key === 'master' ? 'text-base' : 'text-xl'}`}
                >
                  {value ?? '—'}
                </dd>
                {node && (
                  <NButton
                    text
                    size="tiny"
                    onClick={() => {
                      selectedAddress.value = node.address
                    }}
                  >
                    <span class="break-all">{node.address}</span>
                  </NButton>
                )}
              </div>
            ))}
          </dl>
          <div
            class="w-full bg-white rounded-md border"
            style={{ borderColor: themeVars.value.dividerColor }}
          >
            <div class="p-3">
              <h2 class="mb-3 text-base font-semibold">{t('managers.nodes')}</h2>
              <NSpace justify="space-between" align="center">
                <NRadioGroup
                  aria-label={t('managers.role')}
                  value={role.value}
                  size="small"
                  onUpdateValue={(value) => {
                    if (value === 'all' || value === 'worker' || value === 'master') {
                      void setView(value)
                    }
                  }}
                >
                  {(['all', 'worker', 'master'] as const).map((filter) => (
                    <NRadioButton key={filter} value={filter}>
                      {t(`managers.${filter === 'all' ? 'allNodes' : filter}`)}{' '}
                      {refreshedAt.value === undefined ||
                      (filter === 'worker' && resourceUnavailable.value) ||
                      (filter === 'master' && monitorUnavailable.value) ||
                      (filter === 'all' && resourceUnavailable.value && monitorUnavailable.value)
                        ? '—'
                        : rows.value.filter((row) => matchesRole(row, filter)).length}
                    </NRadioButton>
                  ))}
                </NRadioGroup>
                <NInput
                  size="small"
                  value={search.value}
                  inputProps={{ 'aria-label': t('managers.search') }}
                  placeholder={t('managers.search')}
                  clearable
                  onUpdateValue={(value) => {
                    search.value = value
                  }}
                >
                  {{ prefix: () => <NIcon component={SearchOutline} /> }}
                </NInput>
              </NSpace>
              {reportedOnly.value && (
                <NSpace class="mt-2" align="center" size="small">
                  <NTag size="small" type="info">
                    {t('managers.reportedOnly')}
                  </NTag>
                  <NButton text type="primary" onClick={() => void setView('all')}>
                    {t('managers.clearReportedOnly')}
                  </NButton>
                </NSpace>
              )}
            </div>
            {monitorUnavailable.value && (
              <NAlert type="warning">{t('managers.monitor_unavailable')}</NAlert>
            )}
            {resourceUnavailable.value && (
              <NAlert type="warning">
                <NSpace align="center" size="small">
                  <span>{t('managers.resource_unavailable')}</span>
                  {role.value === 'worker' && rows.value.some(hasHealthSample) && (
                    <NButton
                      text
                      type="primary"
                      onClick={() => {
                        search.value = ''
                        void setView('all', true)
                      }}
                    >
                      {t('managers.viewReportingNodes')}
                    </NButton>
                  )}
                </NSpace>
              </NAlert>
            )}
            {collectedAt.value !== undefined && (
              <p
                class="px-3 pb-2 text-xs"
                style={secondaryText.value}
                title={t('managers.snapshot_hint')}
              >
                {t('managers.collected_at')}:{' '}
                {new Date(collectedAt.value).toLocaleString(locale.value.replace('_', '-'))}
              </p>
            )}
            <NDataTable
              columns={columns.value}
              data={filtered.value}
              loading={loading.value}
              rowKey={(row: NodeResources) => row.address}
              pagination={{
                pageSize: 20,
                page: Math.min(page.value, Math.max(1, Math.ceil(filtered.value.length / 20))),
                onUpdatePage: (next) => (page.value = next)
              }}
              tableLayout="fixed"
              scrollX={1135}
              bordered={false}
            />
            <NDrawer
              show={!!selected.value}
              width="min(640px, 100vw)"
              onUpdateShow={(show) => {
                if (!show && !tagLoading.value) closeDetails()
              }}
            >
              <NDrawerContent title={selected.value?.address} closable>
                {selected.value && (
                  <>
                    {renderRoles(selected.value)}
                    <NSpace class="mt-3" align="center" justify="space-between">
                      <h3 class="font-semibold">{t('managers.tags')}</h3>
                      {canEdit(selected.value) && !selectedMonitor.value && (
                        <NButton
                          size="small"
                          onClick={() => {
                            const monitor = selected.value?.monitor
                            if (monitor && canEdit(selected.value)) selectMonitor(monitor)
                          }}
                        >
                          {t('managers.tagEditor.select')}
                        </NButton>
                      )}
                    </NSpace>
                    <p class="my-2 break-all">
                      {formatTags(selected.value.monitor?.tags ?? selected.value.resource?.tags)}
                    </p>
                    {selectedMonitor.value && tagEditor()}
                  </>
                )}
                {selected.value?.resource && (
                  <>
                    <h3>{t('managers.resources')}</h3>
                    <NDescriptions column={1} bordered>
                      {resourceDetails(selected.value.resource).map(([label, value]) => (
                        <NDescriptionsItem key={label} label={label}>
                          {value}
                        </NDescriptionsItem>
                      ))}
                    </NDescriptions>
                  </>
                )}
                <h3 class="py-3">{t('managers.monitoring')}</h3>
                {selected.value && hasHealthSample(selected.value) && selected.value.monitor ? (
                  <div>
                    <NDescriptions column={1} bordered>
                      {[
                        ['cpu', metric(selected.value, 'cpu')],
                        [
                          'heapBytes',
                          `${monitorValue(selected.value, 'heap.memory.used')} / ${monitorValue(selected.value, 'heap.memory.max')}`
                        ],
                        ['physical', monitorValue(selected.value, 'physical.memory.total')],
                        [
                          'gc',
                          `${monitorValue(selected.value, 'minor.gc.count')} / ${monitorValue(selected.value, 'major.gc.count')}`
                        ],
                        ['threads', monitorValue(selected.value, 'thread.count')],
                        ['pending', metric(selected.value, 'pending')],
                        ['queue', metric(selected.value, 'queue')]
                      ].map(([key, value]) => (
                        <NDescriptionsItem key={key} label={t(`managers.${key}`)}>
                          {value}
                        </NDescriptionsItem>
                      ))}
                    </NDescriptions>
                    <details class="mt-4">
                      <summary class="cursor-pointer font-semibold">
                        {t('managers.rawMetrics')}
                      </summary>
                      <NDescriptions class="mt-2" column={1} bordered>
                        {Object.entries(selected.value.monitor).map(([field, value]) => (
                          <NDescriptionsItem key={field} label={field}>
                            {monitorFieldText(field, value)}
                          </NDescriptionsItem>
                        ))}
                      </NDescriptions>
                    </details>
                  </div>
                ) : (
                  <NAlert type="warning">{t('managers.monitor_missing')}</NAlert>
                )}
              </NDrawerContent>
            </NDrawer>
          </div>
        </NLayoutContent>
      </NLayout>
    )
  }
})
