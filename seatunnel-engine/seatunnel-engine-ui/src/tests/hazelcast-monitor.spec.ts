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

import { describe, expect, it, vi } from 'vitest'
import { flushPromises, mount } from '@vue/test-utils'
import { createMemoryHistory, createRouter } from 'vue-router'
import { NCheckbox } from 'naive-ui'
import i18n from '@/locales'
import routes from '@/router/routes'
import * as service from '@/service/service'
import HazelcastMonitor from '@/views/managers/hazelcast'
import { cluster, executorRows, observe, storeRows } from '@/views/managers/hazelcast/model'
import type { Sample, ValidMember } from '@/views/managers/hazelcast/model'

function member(address: string, overrides: Partial<Sample> = {}): ValidMember {
  return {
    address,
    sample: {
      uuid: address,
      master: 'a',
      sampledAt: 40000,
      memberCount: 3,
      partitionCount: 271,
      localSafe: true,
      stores: {
        metrics: {
          engine_state_store_local_owned_entries: 7,
          engine_state_store_local_backup_entries: 3,
          engine_state_store_local_heap_cost_bytes: 101
        }
      },
      executors: {
        system: {
          queue: 3,
          remaining: 100,
          pool: 2,
          max: 2,
          executed: 42,
          shutdown: false,
          terminated: false
        }
      },
      ...overrides
    }
  }
}

describe('Hazelcast monitoring snapshots', () => {
  it('fetches on entry, clears failed samples and stops polling on unmount', async () => {
    const router = createRouter({ history: createMemoryHistory(), routes })
    await router.push('/operations/hazelcast')
    await router.isReady()
    expect(router.currentRoute.value.meta.activeSide).toBe('operations')
    vi.useFakeTimers()
    vi.spyOn(document, 'hidden', 'get').mockReturnValue(false)
    const fetch = vi
      .spyOn(service, 'get')
      .mockResolvedValueOnce({
        now: 40001,
        members: [member('member-test:5801', { master: 'member-test:5801', clusterSafe: true })]
      })
      .mockRejectedValue(new Error('timeout'))
    const wrapper = mount(HazelcastMonitor, { global: { plugins: [router, i18n] } })
    try {
      await flushPromises()
      expect(fetch).toHaveBeenCalledWith('/monitoring/hazelcast')
      expect(wrapper.text()).toContain('member-test:5801')
      const toggle = wrapper.getComponent(NCheckbox).props('onUpdateChecked') as (
        v: boolean
      ) => void
      toggle(true)
      await flushPromises()
      await vi.advanceTimersByTimeAsync(30000)
      await flushPromises()
      expect(fetch).toHaveBeenCalledTimes(2)
      expect(wrapper.text()).not.toContain('member-test:5801')
      wrapper.unmount()
      await vi.advanceTimersByTimeAsync(30000)
      expect(fetch).toHaveBeenCalledTimes(2)
    } finally {
      if (wrapper.exists()) wrapper.unmount()
      vi.restoreAllMocks()
      vi.useRealTimers()
    }
  })

  it('keeps a sampled master on partial collection but never elects a substitute', () => {
    const a = member('a', { clusterSafe: true })
    const b = member('b', { localSafe: false })
    const v = cluster([a, b, { address: 'c', error: 'timeout' }], 40001)
    expect(v.leader?.sample.memberCount).toBe(3)
    expect(v.valid).toHaveLength(2)
    expect(v.unsafe).toEqual([b])
    expect(cluster([b], 40001).leader).toBeUndefined()
    expect(cluster([a], 130001).valid).toHaveLength(0)
    expect(cluster([a], 39999).leader).toBeUndefined()
  })
  it('does not pick a winner even if only one of two claimed masters responded', () => {
    const v = cluster([member('a'), member('b', { master: 'c' })], 40001)
    expect(v.split).toBe(true)
    expect(v.leader).toBeUndefined()
  })
  it('compares only distinct observations by the same process', () => {
    const previous = member('b', { sampledAt: 10000, master: 'b' })
    const current = member('b')
    const rows = observe([current], [previous])
    expect(cluster(rows, 40001).change?.address).toBe('b')
    const repeated = observe([current], rows)
    expect(executorRows(cluster(repeated, 40001).valid)[0]).toMatchObject({
      elapsed: 30000,
      delta: 0,
      review: true
    })
    const replaced = observe([member('b', { uuid: 'new' })], [previous])
    expect(cluster(replaced, 40001).change).toBeUndefined()
    expect(executorRows(cluster(replaced, 40001).valid)[0]).toMatchObject({
      delta: undefined,
      review: false,
      changed: true
    })
  })
  it('suppresses deltas on counter reset, missing previous samples and time reversal', () => {
    const previous = member('a', { sampledAt: 10000 })
    previous.sample.executors.system.executed = 45
    expect(executorRows([member('a')])[0].delta).toBeUndefined()
    expect(executorRows([{ ...member('a'), previous: previous.sample }])[0].delta).toBeUndefined()
    expect(executorRows([{ ...previous, previous: member('a').sample }])[0].delta).toBeUndefined()
  })
  it('counts map coverage per store and keeps backup entries separate', () => {
    expect(storeRows([member('a'), member('b'), member('c', { stores: {} })])).toEqual([
      { name: 'metrics', owned: 14, backup: 6, heap: 202, samples: 2 }
    ])
  })
})
