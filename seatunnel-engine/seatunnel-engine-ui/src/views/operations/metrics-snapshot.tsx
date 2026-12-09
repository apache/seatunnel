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

import { computed, defineComponent, onMounted, onUnmounted, ref } from 'vue'
import { RefreshOutline } from '@vicons/ionicons5'
import { NAlert, NButton, NDataTable, NIcon, NTag, type DataTableColumns } from 'naive-ui'
import { useI18n } from 'vue-i18n'
import { managerService } from '@/service/manager'
import type { Monitor, WorkerResource } from '@/service/manager/types'
import { overviewService } from '@/service/overview'
import type { Overview } from '@/service/overview/types'
import { addressKey, type NodeResources } from '@/views/managers/resources'

const unavailable = '—'

function count(value: unknown): number | undefined {
  if (typeof value !== 'number' && !(typeof value === 'string' && /^\d+$/.test(value))) {
    return undefined
  }
  const number = Number(value)
  return Number.isSafeInteger(number) && number >= 0 ? number : undefined
}

function percent(value: unknown): number | undefined {
  if (typeof value !== 'string' || !/^\d+(\.\d+)?%$/.test(value)) return undefined
  const number = Number(value.slice(0, -1))
  return number <= 100 ? number : undefined
}

function max<T>(rows: T[], read: (row: T) => number | undefined): number | undefined {
  return rows.reduce<number | undefined>((largest, row) => {
    const value = read(row)
    return value === undefined ? largest : Math.max(largest ?? value, value)
  }, undefined)
}

function sum(rows: WorkerResource[], field: 'usedSlots' | 'totalSlots'): number | undefined {
  if (!rows.length) return undefined
  let total = 0
  for (const row of rows) {
    const value = count(row[field])
    if (value === undefined) return undefined
    total += value
  }
  return count(total)
}

function slotCapacity(used: number | undefined, total: number | undefined): string {
  return used === undefined || total === undefined ? unavailable : `${used} / ${total}`
}

const reported = (monitor?: Monitor) =>
  !monitor?.error && (monitor?.isMaster === 'true' || monitor?.isMaster === 'false')

export default defineComponent({
  setup() {
    const { t, locale } = useI18n()
    const label = (key: string) => t(`operations.snapshot.${key}`)
    const overview = ref<Overview | null>(null)
    const health = ref<Monitor[] | null>(null)
    const workers = ref<WorkerResource[] | null>(null)
    const loading = ref(false)
    const refreshedAt = ref<Date | null>(null)
    let mounted = true

    const rows = computed(() => {
      const members = new Map<string, NodeResources>()
      for (const worker of workers.value ?? []) {
        if (typeof worker?.address !== 'string' || !worker.address) continue
        const address = addressKey(worker.address)
        members.set(address, { address, resource: worker })
      }
      for (const monitor of health.value ?? []) {
        if (!monitor?.host || count(monitor.port) === undefined) continue
        const address = addressKey(`${monitor.host}:${monitor.port}`)
        members.set(address, { ...members.get(address), address, monitor })
      }
      return [...members.values()]
    })

    const slots = computed(() => {
      const fixed = (workers.value ?? []).filter((worker) => worker.dynamicSlot === false)
      const dynamic = (workers.value ?? []).filter((worker) => worker.dynamicSlot === true)
      return {
        fixed: slotCapacity(sum(fixed, 'usedSlots'), sum(fixed, 'totalSlots')),
        dynamic: sum(dynamic, 'usedSlots')
      }
    })
    const reporting = computed(() => rows.value.filter((row) => reported(row.monitor)))

    const cards = computed(() => {
      const heap = max(reporting.value, ({ monitor }) => percent(monitor?.['heap.memory.used/max']))
      const master = reporting.value.filter((row) => row.monitor?.isMaster === 'true')
      return [
        [
          'reporting',
          health.value ? `${reporting.value.length} / ${rows.value.length}` : unavailable
        ],
        ['master', master.length === 1 ? master[0].address : unavailable],
        ['running', count(overview.value?.runningJobs) ?? unavailable],
        ['pending', count(overview.value?.pendingJobs) ?? unavailable],
        ['fixedSlots', slots.value.fixed],
        ['dynamicSlots', slots.value.dynamic ?? unavailable],
        ['maxHeap', heap === undefined ? unavailable : `${heap}%`],
        [
          'maxPending',
          max(reporting.value, ({ monitor }) =>
            count(monitor?.['operations.pending.invocations.count'])
          ) ?? unavailable
        ]
      ] as const
    })

    const refresh = async () => {
      if (loading.value) return
      loading.value = true
      // Each response is a separate sample. Clear failed sources so old values never look current.
      const [cluster, nodes, resources] = await Promise.allSettled([
        overviewService.getOverview(),
        managerService.getMonitors(),
        managerService.getWorkerResources()
      ])
      if (!mounted) return
      overview.value = cluster.status === 'fulfilled' ? cluster.value : null
      health.value = nodes.status === 'fulfilled' && Array.isArray(nodes.value) ? nodes.value : null
      workers.value =
        resources.status === 'fulfilled' &&
        resources.value?.available &&
        Array.isArray(resources.value.workers)
          ? resources.value.workers
          : null
      refreshedAt.value = new Date()
      loading.value = false
    }

    onMounted(refresh)
    onUnmounted(() => {
      mounted = false
    })

    const nodeMetric = (row: NodeResources, key: keyof Monitor) =>
      reported(row.monitor) ? row.monitor?.[key] : undefined

    const columns = computed<DataTableColumns<NodeResources>>(() => [
      { title: label('address'), key: 'address', width: 190, ellipsis: { tooltip: true } },
      {
        title: label('status'),
        key: 'status',
        width: 125,
        render: ({ monitor }) => {
          const status = reported(monitor)
            ? 'reported'
            : monitor?.error === 'timeout'
              ? 'timeout'
              : 'unavailable'
          return <NTag type={status === 'reported' ? 'success' : 'warning'}>{label(status)}</NTag>
        }
      },
      {
        title: label('cpu'),
        key: 'cpu',
        width: 110,
        render: (row) => {
          const value = percent(nodeMetric(row, 'load.process'))
          return value === undefined ? unavailable : `${value}%`
        }
      },
      {
        title: label('heap'),
        key: 'heap',
        width: 155,
        render: (row) => {
          const used = nodeMetric(row, 'heap.memory.used')
          const limit = nodeMetric(row, 'heap.memory.max')
          return used && limit ? `${used} / ${limit}` : unavailable
        }
      },
      {
        title: label('slots'),
        key: 'slots',
        width: 175,
        render: ({ resource }) => {
          const used = count(resource?.usedSlots)
          if (resource?.dynamicSlot === true && used !== undefined) {
            return t('operations.snapshot.dynamic', { count: used })
          }
          return resource?.dynamicSlot === false
            ? slotCapacity(used, count(resource.totalSlots))
            : unavailable
        }
      },
      {
        title: label('pendingCalls'),
        key: 'pendingCalls',
        width: 115,
        render: (row) =>
          count(nodeMetric(row, 'operations.pending.invocations.count')) ?? unavailable
      },
      {
        title: label('operationQueue'),
        key: 'operationQueue',
        width: 165,
        render: (row) => count(nodeMetric(row, 'executor.q.operations.size')) ?? unavailable
      },
      {
        title: label('threads'),
        key: 'threads',
        width: 110,
        render: (row) => count(nodeMetric(row, 'thread.count')) ?? unavailable
      }
    ])

    return () => {
      const missing = refreshedAt.value
        ? [
            overview.value === null && label('cluster'),
            health.value === null && label('nodes'),
            workers.value === null && label('resources')
          ].filter(Boolean)
        : []
      return (
        <section class="bg-white p-4 sm:p-6" aria-busy={loading.value}>
          <div class="flex flex-wrap items-center justify-between gap-3">
            <h2 class="text-xl font-semibold">{label('title')}</h2>
            <div class="flex flex-wrap items-center gap-3">
              {refreshedAt.value && (
                <span class="text-sm text-gray-600" role="status">
                  {t('operations.snapshot.lastRefresh', {
                    time: refreshedAt.value.toLocaleString(locale.value.replace('_', '-'))
                  })}
                </span>
              )}
              <NButton loading={loading.value} disabled={loading.value} onClick={refresh}>
                {{
                  icon: () => <NIcon component={RefreshOutline} />,
                  default: () => label('refresh')
                }}
              </NButton>
            </div>
          </div>
          {missing.length > 0 && (
            <NAlert class="mt-4" type="warning">
              {t('operations.snapshot.partial', { sources: missing.join(' / ') })}
            </NAlert>
          )}
          <dl
            class="my-5 grid gap-3"
            style={{ gridTemplateColumns: 'repeat(auto-fit, minmax(min(100%, 12rem), 1fr))' }}
          >
            {cards.value.map(([key, value]) => (
              <div key={key} class="min-w-0 rounded-md border border-gray-200 p-3">
                <dt class="text-sm text-gray-600">{label(key)}</dt>
                <dd class="mt-1 break-all text-lg font-semibold tabular-nums">{value}</dd>
              </div>
            ))}
          </dl>
          <h3 class="mb-3 text-base font-semibold">{label('nodes')}</h3>
          <NDataTable
            columns={columns.value}
            data={rows.value}
            rowKey={(row: NodeResources) => row.address}
            scrollX={1145}
            pagination={{ pageSize: 10 }}
            loading={loading.value}
          />
        </section>
      )
    }
  }
})
