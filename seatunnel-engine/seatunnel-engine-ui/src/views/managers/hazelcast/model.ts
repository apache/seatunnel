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

export interface Executor {
  queue: number
  remaining: number
  pool: number
  max: number
  executed: number
  shutdown: boolean
  terminated: boolean
}

export interface Store {
  engine_state_store_local_owned_entries: number
  engine_state_store_local_backup_entries: number
  engine_state_store_local_heap_cost_bytes: number
}

export interface Sample {
  uuid: string
  sampledAt: number
  master?: string
  memberCount: number
  partitionCount: number
  localSafe: boolean
  clusterSafe?: boolean
  migrating?: boolean
  coordinatorActive?: boolean
  masterChanges?: number
  lastMasterChange?: number
  joins?: number
  lastJoin?: number
  leaves?: number
  lastLeave?: number
  stores: Record<string, Store>
  executors: Record<string, Executor>
}

export interface Member {
  address: string
  sample?: Sample
  error?: 'dispatch' | 'timeout' | 'unavailable' | 'replaced'
}

export interface Snapshot {
  now: number
  members: Member[]
}

export type Observation = Member & { previous?: Sample }
export type ValidMember = Observation & { sample: Sample }

const maxAge = 90000

export function observe(members: Member[], previous: Observation[]): Observation[] {
  const byAddress = new Map(previous.map((row) => [row.address, row]))
  return members.map((row) => {
    const last = byAddress.get(row.address)
    if (!row.sample || !last?.sample) return row
    // Manual refresh can return the same cached sample. Keep the original comparison.
    if (row.sample.uuid === last.sample.uuid && row.sample.sampledAt === last.sample.sampledAt)
      return { ...row, previous: last.previous }
    return { ...row, previous: last.sample }
  })
}

export function cluster(rows: Observation[], now: number) {
  const valid = rows.filter(
    (r): r is ValidMember =>
      !!r.sample && now >= r.sample.sampledAt && now - r.sample.sampledAt <= maxAge
  )
  const views = new Set(valid.map((r) => r.sample.master).filter(Boolean))
  const split = views.size > 1
  const leader = !split && valid.find((r) => r.address === r.sample.master)
  const unsafe = valid.filter((r) => !r.sample.localSafe)
  const change = valid.find(
    ({ sample, previous }) =>
      previous?.uuid === sample.uuid &&
      previous.master &&
      sample.master &&
      previous.master !== sample.master &&
      sample.sampledAt > previous.sampledAt &&
      sample.sampledAt - previous.sampledAt <= maxAge
  )
  return { valid, split, leader: leader || undefined, unsafe, change }
}

export function storeRows(members: ValidMember[]) {
  const rows = new Map<
    string,
    { name: string; owned: number; backup: number; heap: number; samples: number }
  >()
  for (const { sample } of members) {
    for (const [name, store] of Object.entries(sample.stores)) {
      const row = rows.get(name) ?? { name, owned: 0, backup: 0, heap: 0, samples: 0 }
      row.owned += store.engine_state_store_local_owned_entries
      row.backup += store.engine_state_store_local_backup_entries
      row.heap += store.engine_state_store_local_heap_cost_bytes
      row.samples++
      rows.set(name, row)
    }
  }
  return [...rows.values()].sort((a, b) => b.heap - a.heap)
}

export function executorRows(members: ValidMember[]) {
  return members
    .flatMap(({ address, sample, previous }) =>
      Object.entries(sample.executors).map(([name, current]) => {
        const last = previous?.executors[name]
        const changed = !!previous && previous.uuid !== sample.uuid
        const elapsed = previous ? sample.sampledAt - previous.sampledAt : 0
        const comparable =
          last &&
          !changed &&
          elapsed > 0 &&
          elapsed <= maxAge &&
          Number.isSafeInteger(current.executed) &&
          Number.isSafeInteger(last.executed) &&
          current.executed >= last.executed
        const delta = comparable && last ? current.executed - last.executed : undefined
        const review = current.queue > 0 && !!last && last.queue > 0 && delta === 0
        const attention = changed || current.queue > 0 || current.terminated || current.shutdown
        return {
          address,
          sample,
          previous,
          name,
          current,
          last,
          elapsed,
          changed,
          delta,
          review,
          attention
        }
      })
    )
    .sort((a, b) => Number(b.attention) - Number(a.attention) || b.current.queue - a.current.queue)
}
