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

import { afterEach, beforeEach, describe, expect, test, vi } from 'vitest'
import { flushPromises, mount } from '@vue/test-utils'
import { h } from 'vue'
import { createMemoryHistory, createRouter } from 'vue-router'
import {
  darkTheme,
  NButton,
  NCheckbox,
  NConfigProvider,
  NDataTable,
  NDrawer,
  NPopconfirm
} from 'naive-ui'
import i18n from '@/locales'
import type { Monitor, WorkerResource, WorkerResourceSnapshot } from '@/service/manager/types'
import { managerService } from '@/service/manager'
import managers from '@/views/managers'
import routes from '@/router/routes'
import {
  addressKey,
  bytesValue,
  joinResources,
  matchesRole,
  numberValue,
  ratioValue
} from '@/views/managers/resources'

const monitor = (host = 'localhost', port = '5802', master = false) =>
  ({
    isMaster: String(master),
    host,
    port,
    'physical.memory.total': '3.6G',
    'heap.memory.used': '1002.6M',
    'heap.memory.max': '2G',
    'load.process': '10%',
    'thread.count': '24',
    'minor.gc.count': '2',
    'major.gc.count': '0'
  }) as Monitor
const worker = (address = 'localhost:5802', dynamicSlot = false): WorkerResource => ({
  address,
  dynamicSlot,
  totalSlots: 4,
  usedSlots: 3,
  freeSlots: 1,
  cpuUsage: 0,
  memUsage: 0.5,
  availableCpuCores: 0,
  totalCpuCores: 8,
  totalHeapMemoryBytes: 1048576,
  availableHeapMemoryBytes: null,
  runningJobIds: JSON.parse('[9223372036854775807]'),
  tags: { region: 'west' }
})
const snapshot = (workers = [worker()], available = true): WorkerResourceSnapshot => ({
  available,
  collectedAt: 1723017600000,
  workers
})
const deferred = <T>() => {
  let resolve!: (value: T) => void
  const promise = new Promise<T>((done) => {
    resolve = done
  })
  return { promise, resolve }
}

describe('manager resource helpers', () => {
  test.each([
    ['10.0.0.8', '[10.0.0.8]:5801', '10.0.0.8:5801'],
    ['Worker.EXAMPLE', '[WORKER.example]:5801', 'worker.example:5801']
  ])('joins Hazelcast bracketed addresses for %s', (host, address, key) => {
    const monitoring = monitor(host, '5801')
    const resource = worker(address)
    expect(addressKey(address)).toBe(key)
    expect(joinResources([monitoring], [resource])).toEqual([
      { address: key, monitor: monitoring, resource }
    ])
  })
  test('joins bracketed, expanded and compressed IPv6 with host and port', () => {
    expect(addressKey('2001:0db8:0:0:0:0:0:1:5801')).toBe('[2001:db8::1]:5801')
    expect(
      joinResources([monitor('2001:0db8:0:0:0:0:0:1', '5801')], [worker('[2001:db8::1]:5801')])
    ).toHaveLength(1)
    expect(addressKey('[fe80::1%en0]:5801')).toBe('[fe80::1%en0]:5801')
    expect(addressKey('[::1]:80')).toBe('[::1]:80')
  })
  test('preserves unmatched, mixed-role and resource-only workers without inventing resources', () => {
    const rows = joinResources(
      [monitor('missing'), monitor('both', '5802', true)],
      [worker('both:5802'), worker('resources-only:5802')]
    )
    expect(rows).toHaveLength(3)
    expect(rows.find((row) => row.address === 'missing:5802')?.resource).toBeUndefined()
    expect(rows.find((row) => row.address === 'both:5802')?.monitor).toBeDefined()
    expect(rows.find((row) => row.address === 'resources-only:5802')?.monitor).toBeUndefined()
    expect(rows.filter((row) => matchesRole(row, 'master')).map((row) => row.address)).toEqual([
      'both:5802'
    ])
    expect(rows.filter((row) => matchesRole(row, 'worker')).map((row) => row.address)).toEqual([
      'both:5802',
      'resources-only:5802'
    ])
  })
  test('ignores malformed records and distinguishes missing numbers from zero', () => {
    expect(
      joinResources([null, {}, monitor()] as Monitor[], [null, {}, worker()] as WorkerResource[])
    ).toHaveLength(1)
    expect(numberValue(null)).toBe('—')
    expect(numberValue(0)).toBe('0')
    expect(numberValue(NaN)).toBe('—')
    expect(ratioValue(0)).toBe('0.0%')
    expect(ratioValue(0.42)).toBe('42.0%')
    expect(ratioValue(-1)).toBe('—')
    expect(ratioValue(1.5)).toBe('—')
    expect(bytesValue(null)).toBe('—')
    expect(bytesValue(1048576)).toBe('1.0 MiB')
  })
})

describe('managers', () => {
  const wrappers: ReturnType<typeof mount>[] = []
  let visibility: DocumentVisibilityState
  function setVisibility(state: DocumentVisibilityState) {
    visibility = state
    document.dispatchEvent(new Event('visibilitychange'))
  }
  beforeEach(() => {
    vi.useFakeTimers()
    visibility = 'visible'
    vi.spyOn(document, 'visibilityState', 'get').mockImplementation(() => visibility)
    vi.spyOn(managerService, 'getMonitors').mockResolvedValue([monitor()])
    vi.spyOn(managerService, 'getWorkerResources').mockResolvedValue(snapshot())
    vi.spyOn(managerService, 'updateTags').mockResolvedValue({
      status: 'success',
      message: 'update node tags done.'
    })
    i18n.global.locale.value = 'en_US'
  })
  afterEach(() => {
    wrappers.forEach((wrapper) => wrapper.unmount())
    wrappers.length = 0
    vi.restoreAllMocks()
    vi.useRealTimers()
    document.body.innerHTML = ''
  })
  async function setup(path = '/operations', auto = false) {
    const router = createRouter({
      history: createMemoryHistory(),
      routes
    })
    await router.push(path)
    await router.isReady()
    const wrapper = mount(managers, {
      attachTo: document.body,
      global: { plugins: [i18n, router], stubs: { teleport: true } }
    })
    wrappers.push(wrapper)
    if (auto) {
      const update = wrapper.getComponent(NCheckbox).props('onUpdateChecked') as (
        value: boolean
      ) => void
      update(true)
      await flushPromises()
    }
    return { wrapper, router }
  }
  async function openTagEditor(wrapper: ReturnType<typeof mount>) {
    await wrapper
      .findAllComponents(NButton)
      .find((button) => button.text() === 'Details')!
      .trigger('click')
    await flushPromises()
    await wrapper
      .findAllComponents(NButton)
      .find((button) => button.text() === 'Edit Tags')!
      .trigger('click')
  }
  const addresses = (wrapper: ReturnType<typeof mount>) =>
    wrapper
      .getComponent(NDataTable)
      .props('data')
      ?.map((row) => row.address)
  test('updates the summary label color when the UI switches themes', async () => {
    const router = createRouter({ history: createMemoryHistory(), routes })
    await router.push('/operations')
    await router.isReady()
    const wrapper = mount(NConfigProvider, {
      props: { theme: null },
      slots: { default: () => h(managers) },
      global: { plugins: [i18n, router], stubs: { teleport: true } }
    })
    wrappers.push(wrapper)
    await flushPromises()

    const labelColor = () => (wrapper.get('dl dt').element as HTMLElement).style.color
    const lightColor = labelColor()
    expect(lightColor).not.toBe('')

    await wrapper.setProps({ theme: darkTheme })
    const darkColor = labelColor()
    expect(darkColor).not.toBe('')
    expect(darkColor).not.toBe(lightColor)

    await wrapper.setProps({ theme: null })
    expect(labelColor()).toBe(lightColor)
  })

  test('renders fixed slots, monitoring and resource details without lossy job IDs', async () => {
    const { wrapper } = await setup()
    await flushPromises()
    expect(wrapper.text()).toContain('localhost:5802')
    expect(wrapper.text()).toContain('3 / 4 used, 1 free')
    expect(wrapper.text()).toContain('10%')
    expect(wrapper.text()).toContain('Resource response time')
    await wrapper
      .findAllComponents(NButton)
      .find((button) => button.text() === 'Details')!
      .trigger('click')
    await flushPromises()
    expect(document.body.textContent).toContain('0 / 8')
    expect(document.body.textContent).toContain('0.0%')
    expect(document.body.textContent).toContain('heap.memory.max')
    expect(document.body.textContent).not.toContain('922337203685')
    expect(wrapper.findComponent(NDrawer).props('show')).toBe(true)
  })
  test('updates local worker tags behind a confirmation and refetches monitors', async () => {
    vi.mocked(managerService.getMonitors).mockResolvedValue([
      { ...monitor(), uuid: 'worker-1', localMember: true, tags: { zone: 'old' } },
      { ...monitor('remote', '5803'), uuid: 'worker-2', localMember: false, tags: {} }
    ])
    vi.mocked(managerService.getWorkerResources).mockResolvedValue(
      snapshot([worker(), worker('remote:5803')])
    )
    const { wrapper } = await setup()
    await flushPromises()
    await wrapper
      .findAllComponents(NButton)
      .find((button) => button.text() === 'remote:5803')!
      .trigger('click')
    await flushPromises()
    expect(wrapper.findAllComponents(NButton).some((button) => button.text() === 'Edit Tags')).toBe(
      false
    )
    const updateShow = wrapper.getComponent(NDrawer).props('onUpdateShow') as (
      value: boolean
    ) => void
    updateShow(false)
    await flushPromises()
    await openTagEditor(wrapper)
    expect(wrapper.text()).toContain('zone=old')
    expect(wrapper.text()).toContain('localhost:5802')
    await wrapper.get('input[aria-label="Tag value"]').setValue('prod')
    const updateButton = wrapper.findAll('button').find((button) => button.text() === 'Update Tags')
    expect(updateButton).toBeTruthy()
    await updateButton?.trigger('click')
    expect(managerService.updateTags).not.toHaveBeenCalled()
    const confirmations = wrapper.findAllComponents(NPopconfirm)
    expect(confirmations).toHaveLength(2)
    const onPositiveClick = confirmations[1].props('onPositiveClick') as (
      event: MouseEvent
    ) => Promise<void>
    await onPositiveClick(new MouseEvent('click'))
    await flushPromises()
    expect(managerService.updateTags).toHaveBeenCalledTimes(1)
    expect(managerService.updateTags).toHaveBeenCalledWith({
      uuid: 'worker-1',
      tags: { zone: 'prod' }
    })
    expect(wrapper.text()).toContain('Node tags updated.')
    // The table is refetched after the mutation instead of trusting the response.
    expect(managerService.getMonitors).toHaveBeenCalledTimes(2)
  })
  const tagKeys = (wrapper: ReturnType<typeof mount>) =>
    wrapper.findAll<HTMLInputElement>('input[aria-label="Tag key"]')
  const tagValues = (wrapper: ReturnType<typeof mount>) =>
    wrapper.findAll<HTMLInputElement>('input[aria-label="Tag value"]')
  async function addTag(wrapper: ReturnType<typeof mount>) {
    await wrapper
      .findAllComponents(NButton)
      .find((button) => button.text() === 'Add Tag')!
      .trigger('click')
  }
  async function confirmUpdate(wrapper: ReturnType<typeof mount>) {
    const onPositiveClick = wrapper.findAllComponents(NPopconfirm)[1].props('onPositiveClick') as (
      event: MouseEvent
    ) => Promise<void>
    await onPositiveClick(new MouseEvent('click'))
    await flushPromises()
  }
  test('keeps the scheduling key when editing only the value, even for identical key=value text', async () => {
    vi.mocked(managerService.getMonitors).mockResolvedValue([
      {
        ...monitor(),
        uuid: 'worker-1',
        localMember: true,
        tags: { 'zone=region': 'prod', zone: 'region=prod' }
      }
    ])
    const { wrapper } = await setup()
    await flushPromises()
    await openTagEditor(wrapper)
    expect(tagKeys(wrapper).map((input) => input.element.value)).toEqual(['zone=region', 'zone'])
    expect(tagValues(wrapper).map((input) => input.element.value)).toEqual(['prod', 'region=prod'])
    await tagValues(wrapper)[0].setValue('dev')
    await confirmUpdate(wrapper)
    expect(managerService.updateTags).toHaveBeenCalledWith({
      uuid: 'worker-1',
      tags: { 'zone=region': 'dev', zone: 'region=prod' }
    })
  })
  test('keeps untouched tag strings verbatim when adding a tag', async () => {
    // Server tags are arbitrary strings: a key may contain "=", a value may carry whitespace and
    // "__proto__" is an ordinary key. Saving must not rewrite entries the operator did not touch,
    // because the server replaces the whole map and scheduling matches tags exactly.
    const existingTags = Object.fromEntries([
      ['zone=region', 'prod'],
      ['note', ' a=b '],
      ['__proto__', 'literal']
    ] as const)
    vi.mocked(managerService.getMonitors).mockResolvedValue([
      { ...monitor(), uuid: 'worker-1', localMember: true, tags: existingTags }
    ])
    const { wrapper } = await setup()
    await flushPromises()
    await openTagEditor(wrapper)
    expect(tagKeys(wrapper).map((input) => input.element.value)).toEqual(Object.keys(existingTags))
    expect(tagValues(wrapper).map((input) => input.element.value)).toEqual(
      Object.values(existingTags)
    )
    await addTag(wrapper)
    await tagKeys(wrapper)[3].setValue(' owner ')
    await tagValues(wrapper)[3].setValue('team=data')
    await confirmUpdate(wrapper)
    expect(managerService.updateTags).toHaveBeenCalledTimes(1)
    const sentTags = vi.mocked(managerService.updateTags).mock.calls[0][0].tags
    expect(Object.entries(sentTags)).toEqual([
      ['zone=region', 'prod'],
      ['note', ' a=b '],
      ['__proto__', 'literal'],
      ['owner', 'team=data']
    ])
  })
  test.each([
    ['a line break in a key', { 'zone\rregion': 'dev' }],
    ['a line break in a value', { note: 'first\nsecond' }]
  ])('blocks updating when existing tags are unrepresentable: %s', async (_name, tags) => {
    vi.mocked(managerService.getMonitors).mockResolvedValue([
      { ...monitor(), uuid: 'worker-1', localMember: true, tags }
    ])
    const { wrapper } = await setup()
    await flushPromises()
    await openTagEditor(wrapper)
    expect(wrapper.text()).toContain('A tag contains a line break.')
    const updateButton = wrapper
      .findAllComponents(NButton)
      .find((button) => button.text() === 'Update Tags')!
    expect(updateButton.props('disabled')).toBe(true)
    const onPositiveClick = wrapper.findAllComponents(NPopconfirm)[1].props('onPositiveClick') as (
      event: MouseEvent
    ) => Promise<void>
    await onPositiveClick(new MouseEvent('click'))
    await flushPromises()
    expect(managerService.updateTags).not.toHaveBeenCalled()
    // Clear Tags is the explicit way out: after it succeeds the block must be lifted so newly
    // typed tags can be saved without selecting the worker again.
    const onClearClick = wrapper.findAllComponents(NPopconfirm)[0].props('onPositiveClick') as (
      event: MouseEvent
    ) => Promise<void>
    await onClearClick(new MouseEvent('click'))
    await flushPromises()
    expect(managerService.updateTags).toHaveBeenLastCalledWith({ uuid: 'worker-1', tags: {} })
    await tagKeys(wrapper)[0].setValue('zone')
    await tagValues(wrapper)[0].setValue('prod')
    const reopenedUpdate = wrapper
      .findAllComponents(NButton)
      .find((button) => button.text() === 'Update Tags')!
    expect(reopenedUpdate.props('disabled')).toBe(false)
    const confirmAfterClear = wrapper
      .findAllComponents(NPopconfirm)[1]
      .props('onPositiveClick') as typeof onPositiveClick
    await confirmAfterClear(new MouseEvent('click'))
    await flushPromises()
    expect(managerService.updateTags).toHaveBeenLastCalledWith({
      uuid: 'worker-1',
      tags: { zone: 'prod' }
    })
  })
  test('preserves existing keys and empty values when removing and renaming other tags', async () => {
    vi.mocked(managerService.getMonitors).mockResolvedValue([
      {
        ...monitor(),
        uuid: 'worker-1',
        localMember: true,
        tags: { obsolete: 'old', ' zone=region ': 'prod', owner: '' }
      }
    ])
    const { wrapper } = await setup()
    await flushPromises()
    await openTagEditor(wrapper)
    await wrapper.findAll('button[aria-label="Remove tag"]')[0].trigger('click')
    await tagValues(wrapper)[0].setValue('dev')
    await tagKeys(wrapper)[1].setValue(' team=name ')
    await confirmUpdate(wrapper)
    expect(managerService.updateTags).toHaveBeenCalledWith({
      uuid: 'worker-1',
      tags: { ' zone=region ': 'dev', 'team=name': '' }
    })
    expect(tagKeys(wrapper).map((input) => input.element.value)).toEqual([
      ' zone=region ',
      'team=name'
    ])
  })
  test.each(['zone', ' zone '])(
    'rejects duplicate tag key "%s" before calling the server',
    async (duplicate) => {
      vi.mocked(managerService.getMonitors).mockResolvedValue([
        { ...monitor(), uuid: 'worker-1', localMember: true, tags: {} }
      ])
      const { wrapper } = await setup()
      await flushPromises()
      await openTagEditor(wrapper)
      await tagKeys(wrapper)[0].setValue('zone')
      await tagValues(wrapper)[0].setValue('a')
      await addTag(wrapper)
      await tagKeys(wrapper)[1].setValue(duplicate)
      await tagValues(wrapper)[1].setValue('b')
      await confirmUpdate(wrapper)
      expect(managerService.updateTags).not.toHaveBeenCalled()
      expect(wrapper.text()).toContain('Tag keys must be unique.')
    }
  )
  test('rejects blank keys and does not implicitly clear the last tag', async () => {
    vi.mocked(managerService.getMonitors).mockResolvedValue([
      { ...monitor(), uuid: 'worker-1', localMember: true, tags: { zone: 'prod' } }
    ])
    const { wrapper } = await setup()
    await flushPromises()
    await openTagEditor(wrapper)
    await tagKeys(wrapper)[0].setValue('  ')
    await confirmUpdate(wrapper)
    expect(wrapper.text()).toContain('Tag keys cannot be blank.')
    await wrapper.get('button[aria-label="Remove tag"]').trigger('click')
    const updateButton = wrapper
      .findAllComponents(NButton)
      .find((button) => button.text() === 'Update Tags')!
    expect(updateButton.props('disabled')).toBe(true)
    await confirmUpdate(wrapper)
    expect(wrapper.text()).toContain('Enter at least one tag, or use Clear Tags.')
    expect(managerService.updateTags).not.toHaveBeenCalled()
  })
  test('a local master without worker membership cannot edit tags', async () => {
    vi.mocked(managerService.getMonitors).mockResolvedValue([
      { ...monitor('master', '5801', true), uuid: 'master-1', localMember: true, tags: {} }
    ])
    const { wrapper } = await setup('/managers/master')
    await flushPromises()
    await wrapper
      .findAllComponents(NButton)
      .find((button) => button.text() === 'Details')!
      .trigger('click')
    expect(wrapper.text()).not.toContain('Edit Tags')
    expect(wrapper.findAllComponents(NPopconfirm)).toHaveLength(0)
    expect(tagKeys(wrapper)).toHaveLength(0)
    expect(tagValues(wrapper)).toHaveLength(0)
  })
  test('dynamic slots never show tracked totals as capacity', async () => {
    vi.mocked(managerService.getWorkerResources).mockResolvedValue(
      snapshot([worker('localhost:5802', true)])
    )
    const { wrapper } = await setup()
    await flushPromises()
    expect(wrapper.text()).toContain('Dynamic — 3 used (no fixed capacity)')
    expect(wrapper.text()).not.toContain('3 / 4')
  })
  test('redirects old master and worker links and does not resample on role changes', async () => {
    vi.mocked(managerService.getMonitors).mockResolvedValue([
      monitor(),
      monitor('master', '5801', true)
    ])
    const { wrapper, router } = await setup('/managers/master')
    await flushPromises()
    expect(router.currentRoute.value.fullPath).toBe('/operations?role=master')
    expect(addresses(wrapper)).toEqual(['master:5801'])
    await router.push('/managers/workers')
    expect(router.currentRoute.value.fullPath).toBe('/operations?role=worker')
    expect(addresses(wrapper)).toEqual(['localhost:5802'])
    expect(managerService.getMonitors).toHaveBeenCalledTimes(1)
    expect(managerService.getWorkerResources).toHaveBeenCalledTimes(1)
  })
  test('worker table scrolls its action column with bounded slot summaries', async () => {
    const { wrapper } = await setup()
    await flushPromises()
    const table = wrapper.findComponent(NDataTable)
    expect(table.props('tableLayout')).toBe('fixed')
    expect(table.props('scrollX')).toBe(1135)
    const detailsColumn = table
      .props('columns')
      ?.find((column) => 'key' in column && column.key === 'details')
    expect(detailsColumn).toBeDefined()
    expect(detailsColumn?.fixed).toBeUndefined()
    expect(table.props('columns')).toEqual(
      expect.arrayContaining([expect.objectContaining({ key: 'slots', width: 135 })])
    )
  })
  test('shows one mixed-role row and separates timeout from a real zero', async () => {
    vi.mocked(managerService.getMonitors).mockResolvedValue([
      {
        ...monitor('both', '5801', true),
        'heap.memory.used/max': '55.0%',
        'operations.pending.invocations.count': '0'
      },
      { ...monitor('slow'), error: 'timeout' }
    ])
    vi.mocked(managerService.getWorkerResources).mockResolvedValue(
      snapshot([worker('both:5801'), worker('slow:5802', true)])
    )
    const { wrapper, router } = await setup()
    await flushPromises()
    expect(addresses(wrapper)).toEqual(['both:5801', 'slow:5802'])
    expect(wrapper.get('dl').text()).toContain('1 / 2')
    expect(wrapper.get('dl').text()).toContain('55%')
    expect(wrapper.get('dl').text()).toContain('Most pending calls on one node0')
    const timedOut = wrapper
      .findAll('.n-data-table tbody tr')
      .find((row) => row.text().includes('slow:5802'))!
    expect(timedOut.text()).toContain('Timed out')
    expect(timedOut.text()).toContain('Dynamic — 3 used')
    expect(timedOut.text()).not.toContain('10%')
    await router.push('/operations?role=master')
    expect(addresses(wrapper)).toEqual(['both:5801'])
    await router.push('/operations?role=worker')
    expect(addresses(wrapper)).toContain('both:5801')
  })
  test('defaults to manual refresh and pauses opt-in polling while details are open', async () => {
    const { wrapper } = await setup()
    await flushPromises()
    await vi.advanceTimersByTimeAsync(90_000)
    expect(managerService.getMonitors).toHaveBeenCalledTimes(1)
    const update = wrapper.getComponent(NCheckbox).props('onUpdateChecked') as (
      value: boolean
    ) => void
    update(true)
    await wrapper
      .findAllComponents(NButton)
      .find((button) => button.text() === 'Details')!
      .trigger('click')
    await vi.advanceTimersByTimeAsync(90_000)
    expect(managerService.getMonitors).toHaveBeenCalledTimes(1)
    const updateShow = wrapper.getComponent(NDrawer).props('onUpdateShow') as (
      value: boolean
    ) => void
    updateShow(false)
    await flushPromises()
    await vi.advanceTimersByTimeAsync(30_000)
    expect(managerService.getMonitors).toHaveBeenCalledTimes(2)
  })
  test('clears failed resource snapshots and recovers on the next refresh', async () => {
    const { wrapper } = await setup('/operations', true)
    await flushPromises()
    vi.mocked(managerService.getWorkerResources).mockResolvedValueOnce(snapshot([], false))
    await vi.advanceTimersByTimeAsync(30_000)
    expect(wrapper.text()).toContain('Worker resources are unavailable')
    expect(wrapper.text()).not.toContain('3 / 4')
    expect(wrapper.text()).not.toContain('Resource response time:')
    expect(wrapper.text()).toContain('localhost')
    await vi.advanceTimersByTimeAsync(30_000)
    expect(wrapper.text()).toContain('3 / 4')
    expect(wrapper.text()).not.toContain('Worker resources are unavailable')
  })
  test.each(['unavailable response', 'request failure'])(
    'opens the legacy Worker fallback without reclassifying or refetching nodes: %s',
    async (failure) => {
      vi.mocked(managerService.getMonitors).mockResolvedValue([
        { ...monitor('reported'), uuid: 'local', localMember: true },
        { ...monitor('timed-out'), error: 'timeout' }
      ])
      if (failure === 'request failure') {
        vi.mocked(managerService.getWorkerResources).mockRejectedValueOnce(new Error('timeout'))
      } else {
        vi.mocked(managerService.getWorkerResources).mockResolvedValueOnce(snapshot([], false))
      }
      const { wrapper, router } = await setup('/managers/workers?source=bookmark')
      await flushPromises()
      expect(router.currentRoute.value.query).toEqual({ role: 'worker', source: 'bookmark' })
      expect(addresses(wrapper)).toEqual([])
      await wrapper.get('input[aria-label="Search node address or tags"]').setValue('not-a-match')
      await wrapper
        .findAllComponents(NButton)
        .find((button) => button.text() === 'View all reporting nodes')!
        .trigger('click')
      await flushPromises()
      expect(router.currentRoute.value.query).toEqual({ health: 'reported', source: 'bookmark' })
      expect(addresses(wrapper)).toEqual(['reported:5802'])
      const row = wrapper.get('.n-data-table tbody tr')
      expect(row.text()).toContain('Unknown role')
      expect(row.text()).not.toContain('Worker')
      await row.get('button').trigger('click')
      await flushPromises()
      expect(wrapper.text()).not.toContain('Edit Tags')
      const updateShow = wrapper.getComponent(NDrawer).props('onUpdateShow') as (
        value: boolean
      ) => void
      updateShow(false)
      await flushPromises()
      await wrapper
        .findAllComponents(NButton)
        .find((button) => button.text() === 'Show all nodes')!
        .trigger('click')
      await flushPromises()
      expect(addresses(wrapper)).toEqual(['reported:5802', 'timed-out:5802'])
      expect(managerService.getMonitors).toHaveBeenCalledTimes(1)
      expect(managerService.getWorkerResources).toHaveBeenCalledTimes(1)
    }
  )
  test('does not offer the Worker fallback when no node reported health metrics', async () => {
    vi.mocked(managerService.getMonitors).mockResolvedValue([{ ...monitor(), error: 'timeout' }])
    vi.mocked(managerService.getWorkerResources).mockResolvedValue(snapshot([], false))
    const { wrapper } = await setup('/managers/workers')
    await flushPromises()
    expect(wrapper.text()).toContain('Worker resources are unavailable')
    expect(wrapper.text()).not.toContain('View all reporting nodes')
    expect(addresses(wrapper)).toEqual([])
  })
  test('keeps resources when monitoring fails and handles both endpoint failures without leaking errors', async () => {
    vi.mocked(managerService.getMonitors).mockRejectedValueOnce(new Error('secret server response'))
    const { wrapper } = await setup('/operations', true)
    await flushPromises()
    expect(wrapper.text()).toContain('System monitoring is unavailable')
    expect(wrapper.text()).toContain('3 / 4')
    expect(wrapper.text()).not.toContain('secret')
    vi.mocked(managerService.getMonitors).mockRejectedValueOnce(new Error('timeout'))
    vi.mocked(managerService.getWorkerResources).mockRejectedValueOnce(new Error('timeout'))
    await vi.advanceTimersByTimeAsync(30_000)
    expect(wrapper.text()).toContain('Worker resources are unavailable')
    expect(wrapper.findComponent(NDataTable).props('data')).toEqual([])
    expect(wrapper.findComponent(NDataTable).props('loading')).toBe(false)
  })
  test('does not overlap slow requests and applies the current filter to their shared result', async () => {
    const pending = deferred<Monitor[]>()
    vi.mocked(managerService.getMonitors).mockReturnValueOnce(pending.promise)
    const { wrapper, router } = await setup()
    await vi.advanceTimersByTimeAsync(90_000)
    expect(managerService.getMonitors).toHaveBeenCalledTimes(1)
    await router.push('/managers/master')
    await flushPromises()
    expect(managerService.getMonitors).toHaveBeenCalledTimes(1)
    pending.resolve([monitor('old-worker'), monitor('new-master', '5801', true)])
    await flushPromises()
    expect(wrapper.text()).toContain('new-master')
    expect(wrapper.text()).not.toContain('old-worker')
    expect(managerService.getMonitors).toHaveBeenCalledTimes(1)
    expect(managerService.getWorkerResources).toHaveBeenCalledTimes(1)
  })
  test.each(['workers', 'master'])('pauses hidden %s polling and resumes', async (role) => {
    await setup(`/managers/${role}`)
    await flushPromises()
    await vi.advanceTimersByTimeAsync(10_000)
    setVisibility('hidden')
    await vi.advanceTimersByTimeAsync(90_000)
    expect(managerService.getMonitors).toHaveBeenCalledTimes(1)
    setVisibility('visible')
    await flushPromises()
    expect(managerService.getMonitors).toHaveBeenCalledTimes(2)
    await vi.advanceTimersByTimeAsync(29_999)
    expect(managerService.getMonitors).toHaveBeenCalledTimes(2)
    await vi.advanceTimersByTimeAsync(1)
    expect(managerService.getMonitors).toHaveBeenCalledTimes(3)
    expect(managerService.getWorkerResources).toHaveBeenCalledTimes(3)
  })
  test('defers initial loading and hidden route changes until visible', async () => {
    setVisibility('hidden')
    const { wrapper, router } = await setup()
    await router.push('/managers/master')
    await vi.advanceTimersByTimeAsync(90_000)
    expect(managerService.getMonitors).not.toHaveBeenCalled()
    vi.mocked(managerService.getMonitors).mockResolvedValue([monitor('master', '5801', true)])
    setVisibility('visible')
    await flushPromises()
    expect(wrapper.text()).toContain('master:5801')
    expect(managerService.getMonitors).toHaveBeenCalledTimes(1)
    expect(managerService.getWorkerResources).toHaveBeenCalledTimes(1)
  })
  test('does not rearm polling when an in-flight request completes while hidden', async () => {
    const pending = deferred<Monitor[]>()
    vi.mocked(managerService.getMonitors).mockReturnValueOnce(pending.promise)
    const { wrapper, router } = await setup()
    setVisibility('hidden')
    await router.push('/managers/master')
    pending.resolve([monitor('old-worker')])
    await flushPromises()
    await vi.advanceTimersByTimeAsync(90_000)
    expect(managerService.getMonitors).toHaveBeenCalledTimes(1)
    expect(wrapper.findComponent(NDataTable).props('data')).toEqual([])
    vi.mocked(managerService.getMonitors).mockResolvedValue([monitor('master', '5801', true)])
    setVisibility('visible')
    await flushPromises()
    expect(wrapper.text()).toContain('master:5801')
    expect(wrapper.text()).not.toContain('old-worker')
    expect(managerService.getMonitors).toHaveBeenCalledTimes(2)
    expect(managerService.getWorkerResources).toHaveBeenCalledTimes(2)
  })
  test('queues one visible refresh behind an in-flight request without overlapping', async () => {
    const pending = deferred<Monitor[]>()
    const resumed = deferred<Monitor[]>()
    vi.mocked(managerService.getMonitors)
      .mockReturnValueOnce(pending.promise)
      .mockReturnValueOnce(resumed.promise)
    const { wrapper } = await setup('/operations', true)
    setVisibility('hidden')
    setVisibility('visible')
    setVisibility('hidden')
    setVisibility('visible')
    await vi.advanceTimersByTimeAsync(90_000)
    expect(managerService.getMonitors).toHaveBeenCalledTimes(1)
    pending.resolve([monitor('old-worker')])
    await flushPromises()
    expect(managerService.getMonitors).toHaveBeenCalledTimes(2)
    expect(wrapper.text()).not.toContain('old-worker')
    await vi.advanceTimersByTimeAsync(90_000)
    expect(managerService.getMonitors).toHaveBeenCalledTimes(2)
    resumed.resolve([monitor()])
    await flushPromises()
    await vi.advanceTimersByTimeAsync(30_000)
    expect(managerService.getMonitors).toHaveBeenCalledTimes(3)
    expect(managerService.getWorkerResources).toHaveBeenCalledTimes(3)
  })
  test('unmount removes the visibility listener and prevents restarting', async () => {
    const addListener = vi.spyOn(document, 'addEventListener')
    const removeListener = vi.spyOn(document, 'removeEventListener')
    const { wrapper } = await setup()
    await flushPromises()
    const listener = addListener.mock.calls.find(([event]) => event === 'visibilitychange')?.[1]
    expect(listener).toBeTypeOf('function')
    setVisibility('hidden')
    wrapper.unmount()
    wrappers.length = 0
    expect(removeListener).toHaveBeenCalledWith('visibilitychange', listener)
    setVisibility('visible')
    await vi.advanceTimersByTimeAsync(90_000)
    expect(managerService.getMonitors).toHaveBeenCalledTimes(1)
    expect(managerService.getWorkerResources).toHaveBeenCalledTimes(1)
  })
  test('unmount ignores in-flight completion and never schedules another poll', async () => {
    const pending = deferred<Monitor[]>()
    vi.mocked(managerService.getMonitors).mockReturnValueOnce(pending.promise)
    const { wrapper } = await setup()
    wrapper.unmount()
    wrappers.length = 0
    pending.resolve([monitor()])
    await flushPromises()
    await vi.advanceTimersByTimeAsync(90_000)
    expect(managerService.getMonitors).toHaveBeenCalledTimes(1)
  })
  test('unmount cancels a scheduled poll and malformed records do not stop refresh', async () => {
    vi.mocked(managerService.getMonitors).mockResolvedValueOnce([null, {}, monitor()] as Monitor[])
    vi.mocked(managerService.getWorkerResources).mockResolvedValueOnce(
      snapshot([null, {}, worker()] as WorkerResource[])
    )
    const { wrapper } = await setup('/operations', true)
    await flushPromises()
    expect(wrapper.text()).toContain('3 / 4')
    await vi.advanceTimersByTimeAsync(30_000)
    expect(managerService.getMonitors).toHaveBeenCalledTimes(2)
    wrapper.unmount()
    wrappers.length = 0
    await vi.advanceTimersByTimeAsync(90_000)
    expect(managerService.getMonitors).toHaveBeenCalledTimes(2)
  })
})
