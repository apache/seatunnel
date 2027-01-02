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

import { computed, defineComponent, onBeforeUnmount, onMounted, ref, shallowRef, watch } from 'vue'
import type { VNode } from 'vue'
import { useI18n } from 'vue-i18n'
import { useRoute, useRouter } from 'vue-router'
import { RefreshOutline } from '@vicons/ionicons5'
import {
  NAlert,
  NButton,
  NCheckbox,
  NDataTable,
  NDrawer,
  NDrawerContent,
  NIcon,
  NInput,
  NLayout,
  NLayoutContent,
  NSelect,
  NSpace,
  NTabPane,
  NTabs,
  NTag,
  useThemeVars
} from 'naive-ui'
import type { DataTableColumns } from 'naive-ui'
import { get } from '@/service/service'
import { cluster, executorRows, observe, storeRows } from './model'
import type { Observation, Sample, Snapshot } from './model'

const number = (v?: number) => (v == null || v < 0 ? '—' : v.toLocaleString())
const mib = (bytes: number) =>
  bytes < 0 ? '—' : (bytes / 1048576).toLocaleString(undefined, { maximumFractionDigits: 3 })
const time = (v?: number) => (v ? new Date(v).toLocaleString() : '—')

export default defineComponent({
  name: 'HazelcastMonitor',
  setup() {
    const { t } = useI18n()
    const h = (key: string) => t('managers.hazelcast.' + key)
    const router = useRouter()
    const route = useRoute()
    const theme = useThemeVars()
    const loading = ref(false)
    const failed = ref(false)
    const auto = ref(false)
    const rows = shallowRef<Observation[]>([])
    const now = ref(0)
    const view = computed(() => cluster(rows.value, now.value))
    const drawer = shallowRef<{ title: string; body: () => VNode }>()
    const member = ref('')
    const search = ref('')
    const attention = ref(false)
    let disposed = false
    let timer: ReturnType<typeof setTimeout> | undefined
    let expiry: ReturnType<typeof setTimeout> | undefined

    function schedule() {
      clearTimeout(timer)
      if (!disposed && auto.value && !loading.value && !document.hidden && !drawer.value)
        timer = setTimeout(refresh, 30000)
    }

    // Age snapshots even if automatic refresh is off. Use the server clock for sample age.
    function expire(serverTime: number, received: number) {
      clearTimeout(expiry)
      now.value = serverTime + Math.max(0, Date.now() - received)
      const times = view.value.valid.map((row) => row.sample.sampledAt)
      if (times.length)
        expiry = setTimeout(
          () => {
            drawer.value = undefined
            expire(serverTime, received)
          },
          Math.min(...times) + 90001 - now.value
        )
    }
    async function refresh() {
      if (disposed || loading.value) return
      clearTimeout(timer)
      loading.value = true
      try {
        const data = await get<Snapshot>('/monitoring/hazelcast')
        if (disposed) return
        if (!Array.isArray(data.members) || !Number.isFinite(data.now))
          throw new Error('Invalid snapshot')
        rows.value = observe(data.members, rows.value)
        failed.value = false
        expire(data.now, Date.now())
        if (!view.value.valid.some((r) => r.address === member.value)) member.value = ''
      } catch {
        if (!disposed) {
          rows.value = []
          member.value = ''
          failed.value = true
          clearTimeout(expiry)
        }
      } finally {
        loading.value = false
        schedule()
      }
    }
    watch([auto, drawer], schedule)
    onMounted(() => {
      document.addEventListener('visibilitychange', schedule)
      void refresh()
    })
    onBeforeUnmount(() => {
      disposed = true
      document.removeEventListener('visibilitychange', schedule)
      clearTimeout(timer)
      clearTimeout(expiry)
    })

    const selected = computed(() =>
      member.value
        ? view.value.valid.filter((r) => r.address === member.value)
        : view.value.split
          ? []
          : view.value.valid
    )
    const maps = computed(() => storeRows(selected.value))
    const pools = computed(() => executorRows(selected.value))
    const secondary = computed(() => ({ color: theme.value.textColor2 }))
    const validSet = computed(() => new Set(view.value.valid.map((row) => row.address)))
    const safety = (v?: boolean) =>
      v == null ? (
        h('unknown')
      ) : (
        <NTag size="small" type={v ? 'success' : 'warning'}>
          {h(v ? 'safe' : 'unsafe')}
        </NTag>
      )
    const yesNo = (v?: boolean) => h(v == null ? 'unknown' : v ? 'yes' : 'no')
    const info = (values: [string, string | number | VNode][]) => (
      <dl>
        {values.map(([label, v]) => (
          <div key={label} class="flex flex-wrap justify-between gap-2 border-b py-3">
            <dt style={secondary.value}>{label}</dt>
            <dd class="break-all">{v}</dd>
          </div>
        ))}
      </dl>
    )
    const link = (title: string, body: () => VNode, label = t('managers.details')) => (
      <NButton text type="primary" onClick={() => (drawer.value = { title, body })}>
        {label}
      </NButton>
    )
    const summary = (values: [string, string | number | VNode][]) => (
      <dl
        class="mb-4 grid grid-cols-2 gap-px overflow-hidden rounded-md border xl:grid-cols-4"
        style={{ backgroundColor: theme.value.dividerColor, borderColor: theme.value.dividerColor }}
      >
        {values.map(([key, v]) => (
          <div key={key} class="min-w-0 bg-white p-3">
            <dt class="text-xs" style={secondary.value}>
              {h(key)}
            </dt>
            <dd class="mt-1 break-all text-lg font-semibold">{v}</dd>
          </div>
        ))}
      </dl>
    )
    const coverage = (count: number, total: number) => count + ' / ' + total
    const sampleStatus = (row: Observation) => {
      if (row.error === 'timeout') return t('managers.timeout')
      if (row.error === 'replaced') return h('replaced')
      return row.sample ? h('expired') : t('managers.unavailable')
    }
    const memberDetail = (row: Observation) => {
      const s = row.sample
      if (!s || !validSet.value.has(row.address)) return <p>{sampleStatus(row)}</p>
      return info([
        [h('uuid'), s.uuid],
        [h('sampledAt'), time(s.sampledAt)],
        [h('reportedMaster'), s.master ?? '—'],
        [h('count'), s.memberCount],
        [h('partitions'), s.partitionCount],
        [h('localSafe'), safety(s.localSafe)],
        ...(s.master === row.address ? masterFields(s) : [])
      ])
    }
    function masterFields(s: Sample): [string, string | VNode][] {
      return [
        [h('clusterSafe'), safety(s.clusterSafe)],
        [h('migrating'), yesNo(s.migrating)],
        [h('coordinator'), yesNo(s.coordinatorActive)]
      ]
    }
    function members() {
      const { valid, leader, unsafe, change, split } = view.value
      const s = leader?.sample
      const columns: DataTableColumns<Observation> = [
        {
          key: 'address',
          title: t('managers.address'),
          render: (r) => link(r.address, () => memberDetail(r), r.address)
        },
        {
          key: 'sampledAt',
          title: h('sampledAt'),
          width: 192,
          render: (r) =>
            validSet.value.has(r.address) ? time(r.sample?.sampledAt) : sampleStatus(r)
        },
        {
          key: 'master',
          title: h('reportedMaster'),
          render: (r) => (validSet.value.has(r.address) ? (r.sample?.master ?? '—') : '—')
        },
        {
          key: 'count',
          title: h('count'),
          width: 104,
          render: (r) => (validSet.value.has(r.address) ? r.sample?.memberCount : '—')
        },
        {
          key: 'safe',
          title: h('localSafe'),
          render: (r) => safety(validSet.value.has(r.address) ? r.sample?.localSafe : undefined)
        },
        {
          key: 'details',
          title: t('managers.details'),
          width: 90,
          render: (r) => link(r.address, () => memberDetail(r))
        }
      ]
      const leaders = valid.filter((r) => r.sample.master === r.address)
      return (
        <div>
          {summary([
            ['master', leader?.address ?? h('unknown')],
            ['count', number(s?.memberCount)],
            ['clusterSafe', safety(s?.clusterSafe)],
            ['migrating', yesNo(s?.migrating)]
          ])}
          <NSpace class="mb-4" size="large">
            <span>
              {h('partitions')}: {number(s?.partitionCount)}
            </span>
            <span>
              {h('localUnsafe')}: {valid.length ? coverage(unsafe.length, valid.length) : '—'}
            </span>
            <span>
              {h('coordinator')}: {yesNo(s?.coordinatorActive)}
            </span>
          </NSpace>
          {split &&
            leaders.map((r) => (
              <div class="mb-4" key={r.address}>
                <b>
                  {r.address} · {time(r.sample.sampledAt)}
                </b>
                {info(masterFields(r.sample))}
              </div>
            ))}
          {s && (
            <section class="mb-4 rounded-md border bg-white p-4">
              <h2 class="mb-3 text-base font-semibold">
                {h('events')} · {leader?.address}
              </h2>
              {change && (
                <div class="mb-3">
                  <div class="break-all font-semibold">
                    {change.previous?.master} ({time(change.previous?.sampledAt)}) →{' '}
                    {change.sample.master} ({time(change.sample.sampledAt)})
                  </div>
                  <span style={secondary.value}>
                    {h('observed')}: {change.address}
                  </span>
                </div>
              )}
              <div class="grid gap-3 md:grid-cols-3">
                {(
                  [
                    ['masterChanges', s.masterChanges, s.lastMasterChange],
                    ['joins', s.joins, s.lastJoin],
                    ['leaves', s.leaves, s.lastLeave]
                  ] as const
                ).map(([key, count, at]) => (
                  <div key={key}>
                    <div>
                      {h(key)}: <b>{number(count)}</b>
                    </div>
                    <small style={secondary.value}>{time(at)}</small>
                  </div>
                ))}
              </div>
              <p class="mt-3 text-xs" style={secondary.value}>
                {h('eventText')}
              </p>
            </section>
          )}
          <h2 class="mb-3 text-base font-semibold">{h('views')}</h2>
          <NDataTable
            data={rows.value}
            columns={columns}
            scrollX={965}
            pagination={{ pageSize: 20 }}
          />
        </div>
      )
    }

    const memberFilter = () => (
      <NSelect
        style={{ width: 'min(290px, 75vw)' }}
        value={member.value}
        options={[
          { label: h(view.value.split ? 'choose' : 'all'), value: '' },
          ...view.value.valid.map((r) => ({ label: r.address, value: r.address }))
        ]}
        onUpdateValue={(v) => (member.value = v)}
      />
    )
    function stores() {
      type Row = ReturnType<typeof storeRows>[number]
      const total = (key: 'owned' | 'backup' | 'heap') => maps.value.reduce((n, r) => n + r[key], 0)
      const expected = member.value ? 1 : rows.value.length
      const subtotal = maps.value.some((r) => r.samples !== expected)
      const columns: DataTableColumns<Row> = [
        { key: 'name', title: h('store'), width: 310, sorter: 'default' },
        { key: 'samples', title: h('coverage'), render: (r) => coverage(r.samples, expected) },
        { key: 'owned', title: h('owned'), sorter: 'default', render: (r) => number(r.owned) },
        { key: 'backup', title: h('backup'), sorter: 'default', render: (r) => number(r.backup) },
        { key: 'heap', title: h('heap'), sorter: 'default', render: (r) => mib(r.heap) },
        {
          key: 'details',
          title: t('managers.details'),
          width: 90,
          render: (r) =>
            link(r.name, () => (
              <div>
                {rows.value
                  .filter((m) => !view.value.split || m.address === member.value)
                  .map((m) => {
                    const local = validSet.value.has(m.address)
                      ? m.sample?.stores[r.name]
                      : undefined
                    return (
                      <div class="mb-4" key={m.address}>
                        <b>{m.address}</b>
                        {local ? (
                          info([
                            [h('owned'), number(local.engine_state_store_local_owned_entries)],
                            [h('backup'), number(local.engine_state_store_local_backup_entries)],
                            [h('heap'), mib(local.engine_state_store_local_heap_cost_bytes)]
                          ])
                        ) : (
                          <p>{t('managers.unavailable')}</p>
                        )}
                      </div>
                    )
                  })}
              </div>
            ))
        }
      ]
      return (
        <div>
          <NSpace class="mb-3" justify="space-between">
            {memberFilter()}
            <NInput
              clearable
              placeholder={h('search')}
              value={search.value}
              onUpdateValue={(v) => (search.value = v)}
            />
          </NSpace>
          <p class="mb-3" style={secondary.value}>
            {h('mapText')}
          </p>
          {maps.value.length ? (
            <>
              {subtotal && (
                <NAlert type="warning" class="mb-3">
                  {h('subtotal')}
                </NAlert>
              )}
              {summary([
                ['stores', maps.value.length],
                ['owned', number(total('owned'))],
                ['backup', number(total('backup'))],
                ['heap', mib(total('heap'))]
              ])}
              <NDataTable
                columns={columns}
                data={maps.value.filter((r) =>
                  r.name.toLowerCase().includes(search.value.toLowerCase().trim())
                )}
                scrollX={980}
              />
            </>
          ) : (
            <p>{h(view.value.split && !member.value ? 'choose' : 'noData')}</p>
          )}
        </div>
      )
    }
    function executors() {
      type Row = ReturnType<typeof executorRows>[number]
      const columns: DataTableColumns<Row> = [
        { key: 'address', title: t('managers.address'), width: 180 },
        { key: 'name', title: h('executor') },
        {
          key: 'queue',
          title: h('queue'),
          sorter: (a, b) => a.current.queue - b.current.queue,
          render: (r) => number(r.current.queue)
        },
        {
          key: 'remaining',
          title: h('remaining'),
          render: (r) =>
            r.current.remaining === 2147483647 ? h('unbounded') : number(r.current.remaining)
        },
        { key: 'pool', title: h('pool'), render: (r) => coverage(r.current.pool, r.current.max) },
        { key: 'delta', title: h('delta'), render: (r) => number(r.delta) },
        {
          key: 'elapsed',
          title: h('elapsed'),
          render: (r) => (r.delta == null ? '—' : number(r.elapsed / 1000))
        },
        {
          key: 'status',
          title: h('status'),
          width: 168,
          render: (r) => {
            const status = r.current.terminated
              ? 'terminated'
              : r.current.shutdown
                ? 'shutdown'
                : r.changed
                  ? 'replaced'
                  : r.review
                    ? 'review'
                    : r.current.queue > 0
                      ? 'queue'
                      : 'running'
            return <span class={r.attention ? 'font-semibold' : ''}>{h(status)}</span>
          }
        },
        {
          key: 'details',
          title: t('managers.details'),
          width: 90,
          render: (r) =>
            link(r.address + ' · ' + r.name, () => (
              <div>
                {r.previous && r.last && (
                  <>
                    <b>{h('previous')}</b>
                    {info([
                      [h('sampledAt'), time(r.previous.sampledAt)],
                      [h('uuid'), r.previous.uuid],
                      [h('queue'), number(r.last.queue)],
                      [h('executed'), number(r.last.executed)]
                    ])}
                  </>
                )}
                <h3 class="mt-3 font-semibold">{h('current')}</h3>
                {info([
                  [h('sampledAt'), time(r.sample.sampledAt)],
                  [h('uuid'), r.sample.uuid],
                  [h('queue'), number(r.current.queue)],
                  [h('executed'), number(r.current.executed)],
                  [h('shutdown'), yesNo(r.current.shutdown)],
                  [h('terminated'), yesNo(r.current.terminated)]
                ])}
              </div>
            ))
        }
      ]
      return (
        <div>
          <NSpace class="mb-3" align="center" justify="space-between">
            {memberFilter()}
            <NCheckbox checked={attention.value} onUpdateChecked={(v) => (attention.value = v)}>
              {h('attention')} ({pools.value.filter((r) => r.attention).length})
            </NCheckbox>
          </NSpace>
          <p class="mb-3" style={secondary.value}>
            {h('executorText')}
          </p>
          {view.value.split && !member.value ? (
            <p>{h('choose')}</p>
          ) : (
            <NDataTable
              columns={columns}
              data={attention.value ? pools.value.filter((r) => r.attention) : pools.value}
              scrollX={1100}
              pagination={{ pageSize: 20 }}
            />
          )}
        </div>
      )
    }
    const sources = () => (
      <div>
        {['sourceText', 'eventText', 'mapText', 'executorText'].map((key) => (
          <p key={key} class="mb-4">
            {h(key)}
          </p>
        ))}
        <code>GET /monitoring/hazelcast</code>
      </div>
    )
    return () => {
      const { valid, split, leader } = view.value
      return (
        <NLayout>
          <NLayoutContent>
            <NSpace class="mb-4" justify="space-between" align="center">
              <h1 class="text-2xl font-bold">
                <NButton
                  text
                  type="primary"
                  onClick={() => void router.push({ name: 'operations', query: route.query })}
                >
                  {t('managers.managers')}
                </NButton>{' '}
                / Hazelcast
              </h1>
              <NSpace align="center">
                <NCheckbox checked={auto.value} onUpdateChecked={(v) => (auto.value = v)}>
                  {t('managers.autoRefresh')}
                </NCheckbox>
                <NButton type="primary" loading={loading.value} onClick={() => void refresh()}>
                  {{
                    icon: () => <NIcon component={RefreshOutline} />,
                    default: () => t('managers.refresh')
                  }}
                </NButton>
              </NSpace>
            </NSpace>
            <NSpace class="mb-3" justify="space-between">
              <span>
                {h('coverage')}: {coverage(valid.length, rows.value.length)} · {h('latest')}:{' '}
                {time(Math.max(0, ...valid.map((r) => r.sample.sampledAt)))}
              </span>
              {link(h('source'), sources, h('source'))}
            </NSpace>
            {failed.value && <NAlert type="error">{h('loadError')}</NAlert>}
            {split && (
              <NAlert type="error" class="mb-3">
                {h('split')}
              </NAlert>
            )}
            {!failed.value && !loading.value && !split && !leader && (
              <NAlert type="warning" class="mb-3">
                {h('noMaster')}
              </NAlert>
            )}
            {valid.length < rows.value.length && (
              <NAlert type="warning" class="mb-3">
                {h('partial')}
              </NAlert>
            )}
            <NTabs type="line">
              <NTabPane name="members" tab={h('members')}>
                {members()}
              </NTabPane>
              <NTabPane name="stores" tab={h('stores')}>
                {stores()}
              </NTabPane>
              <NTabPane name="executors" tab={h('executors')}>
                {executors()}
              </NTabPane>
            </NTabs>
            <NDrawer
              show={!!drawer.value}
              width="min(540px, 100vw)"
              onUpdateShow={(v) => {
                if (!v) drawer.value = undefined
              }}
            >
              <NDrawerContent title={drawer.value?.title} closable>
                {drawer.value?.body()}
              </NDrawerContent>
            </NDrawer>
          </NLayoutContent>
        </NLayout>
      )
    }
  }
})
