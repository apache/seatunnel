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

import { describe, test, expect, vi, afterEach } from 'vitest'
import { flushPromises, mount } from '@vue/test-utils'
import i18n from '@/locales'
import checkpoints from '@/views/jobs/checkpoints'
import { JobsService } from '@/service/job'
import type { CheckpointInfo } from '@/service/job/types'

const routerState = vi.hoisted(() => ({
  push: vi.fn()
}))

vi.mock('vue-router', () => ({
  useRouter: () => ({
    push: routerState.push
  })
}))

describe('checkpoints', () => {
  afterEach(() => {
    vi.restoreAllMocks()
    routerState.push.mockReset()
  })

  test('restores all checkpoint pipelines with an explicit source and mode', async () => {
    vi.spyOn(JobsService, 'getCheckpointOverview').mockResolvedValue({
      jobId: '123456789',
      updatedAt: 1720000000123,
      pipelines: [
        {
          pipelineId: 1,
          counts: {
            triggered: 1,
            completed: 1,
            failed: 0,
            inProgress: 0,
            restored: 0
          },
          latestCompleted: {
            checkpointId: 10,
            checkpointType: 'checkpoint',
            status: 'COMPLETED'
          }
        },
        {
          pipelineId: 2,
          counts: {
            triggered: 1,
            completed: 1,
            failed: 0,
            inProgress: 0,
            restored: 0
          },
          latestCompleted: {
            checkpointId: 11,
            checkpointType: 'checkpoint',
            status: 'COMPLETED'
          }
        }
      ]
    })
    vi.spyOn(JobsService, 'getCheckpointHistory').mockResolvedValue([])

    const wrapper = mount(checkpoints, {
      props: {
        jobId: '123456789',
        jobStatus: 'FINISHED'
      },
      global: {
        plugins: [i18n]
      }
    })

    await flushPromises()
    const restoreButton = wrapper
      .findAll('button')
      .find((button) => button.text() === 'Restore From Checkpoint')
    expect(restoreButton).toBeTruthy()
    await restoreButton?.trigger('click')
    expect(routerState.push).toHaveBeenCalledWith({
      name: 'jobs',
      query: {
        restoreMode: 'CHECKPOINT',
        restoreSourceJobId: '123456789'
      }
    })
    wrapper.unmount()
  })

  test('offers savepoint restore only when every pipeline has a savepoint', async () => {
    vi.spyOn(JobsService, 'getCheckpointOverview').mockResolvedValue({
      jobId: '123456789',
      updatedAt: 1720000000123,
      pipelines: [
        {
          pipelineId: 1,
          counts: {
            triggered: 1,
            completed: 1,
            failed: 0,
            inProgress: 0,
            restored: 0
          },
          latestSavepoint: {
            checkpointId: 11,
            checkpointType: 'savepoint',
            status: 'COMPLETED'
          }
        },
        {
          pipelineId: 2,
          counts: {
            triggered: 1,
            completed: 1,
            failed: 0,
            inProgress: 0,
            restored: 0
          },
          latestSavepoint: {
            checkpointId: 12,
            checkpointType: 'savepoint',
            status: 'COMPLETED'
          }
        }
      ]
    })
    vi.spyOn(JobsService, 'getCheckpointHistory').mockResolvedValue([])

    const wrapper = mount(checkpoints, {
      props: {
        jobId: '123456789',
        jobStatus: 'FINISHED'
      },
      global: {
        plugins: [i18n]
      }
    })

    await flushPromises()
    const restoreButton = wrapper
      .findAll('button')
      .find((button) => button.text() === 'Restore From Savepoint')
    expect(restoreButton).toBeTruthy()
    await restoreButton?.trigger('click')
    expect(routerState.push).toHaveBeenCalledWith({
      name: 'jobs',
      query: {
        restoreMode: 'SAVEPOINT',
        restoreSourceJobId: '123456789'
      }
    })
    wrapper.unmount()
  })

  test('blocks restore while the source job is active and enables it after stopping', async () => {
    vi.spyOn(JobsService, 'getCheckpointOverview').mockResolvedValue({
      jobId: '123456789',
      updatedAt: 1720000000123,
      pipelines: [
        {
          pipelineId: 1,
          counts: { triggered: 1, completed: 1, failed: 0, inProgress: 0, restored: 0 },
          latestCompleted: {
            checkpointId: 10,
            checkpointType: 'checkpoint',
            status: 'COMPLETED'
          }
        }
      ]
    })
    vi.spyOn(JobsService, 'getCheckpointHistory').mockResolvedValue([])

    const wrapper = mount(checkpoints, {
      props: { jobId: '123456789', jobStatus: 'RUNNING' },
      global: { plugins: [i18n] }
    })

    await flushPromises()
    const restoreButton = wrapper
      .findAll('button')
      .find((button) => button.text() === 'Restore From Checkpoint')
    expect(restoreButton?.attributes('disabled')).toBeDefined()
    expect(wrapper.text()).toContain('Stop, savepoint-stop, or cancel this job')
    await restoreButton?.trigger('click')
    expect(routerState.push).not.toHaveBeenCalled()

    await wrapper.setProps({ jobStatus: 'FINISHED' })
    expect(restoreButton?.attributes('disabled')).toBeUndefined()
    await restoreButton?.trigger('click')
    expect(routerState.push).toHaveBeenCalledWith({
      name: 'jobs',
      query: { restoreMode: 'CHECKPOINT', restoreSourceJobId: '123456789' }
    })
    wrapper.unmount()
  })

  test('renders "-" and hides savepoint restore when latestSavepoint is an empty object', async () => {
    vi.spyOn(JobsService, 'getCheckpointOverview').mockResolvedValue({
      jobId: '123456789',
      updatedAt: 1720000000123,
      pipelines: [
        {
          pipelineId: 1,
          counts: {
            triggered: 1,
            completed: 1,
            failed: 0,
            inProgress: 0,
            restored: 0
          },
          latestCompleted: {
            checkpointId: 10,
            checkpointType: 'checkpoint',
            status: 'COMPLETED'
          },
          latestFailed: {} as CheckpointInfo,
          latestSavepoint: {} as CheckpointInfo
        }
      ]
    })
    vi.spyOn(JobsService, 'getCheckpointHistory').mockResolvedValue([])

    const wrapper = mount(checkpoints, {
      props: {
        jobId: '123456789',
        jobStatus: 'FINISHED'
      },
      global: {
        plugins: [i18n]
      }
    })

    await flushPromises()
    expect(wrapper.text()).toContain('checkpoint #10')
    expect(wrapper.text()).not.toContain('- #undefined')
    expect(wrapper.text()).not.toContain('undefined')

    const pipelineRowCells = wrapper.findAll('tbody tr')[0]?.findAll('td') || []
    expect(pipelineRowCells[pipelineRowCells.length - 1]?.text()).toBe('-')

    const checkpointRestoreButton = wrapper
      .findAll('button')
      .find((button) => button.text() === 'Restore From Checkpoint')
    const savepointRestoreButton = wrapper
      .findAll('button')
      .find((button) => button.text() === 'Restore From Savepoint')
    expect(checkpointRestoreButton).toBeTruthy()
    expect(savepointRestoreButton).toBeUndefined()
    wrapper.unmount()
  })

  test('handles empty, null, and undefined checkpoint payloads without exposing restore actions', async () => {
    vi.spyOn(JobsService, 'getCheckpointOverview').mockResolvedValue({
      jobId: '123456789',
      updatedAt: 1720000000123,
      pipelines: [
        {
          pipelineId: 1,
          counts: { triggered: 0, completed: 0, failed: 0, inProgress: 0, restored: 0 },
          latestCompleted: {} as CheckpointInfo,
          latestSavepoint: {} as CheckpointInfo
        },
        {
          pipelineId: 2,
          counts: { triggered: 0, completed: 0, failed: 0, inProgress: 0, restored: 0 },
          latestCompleted: null,
          latestSavepoint: undefined
        }
      ]
    })
    vi.spyOn(JobsService, 'getCheckpointHistory').mockResolvedValue([
      {
        pipelineId: 1,
        checkpoint: {} as CheckpointInfo
      }
    ])

    const wrapper = mount(checkpoints, {
      props: {
        jobId: '123456789',
        jobStatus: 'FINISHED'
      },
      global: {
        plugins: [i18n]
      }
    })

    await flushPromises()
    expect(wrapper.text()).not.toContain('#undefined')
    expect(
      wrapper.findAll('button').find((button) => button.text() === 'Restore From Checkpoint')
    ).toBeUndefined()
    expect(
      wrapper.findAll('button').find((button) => button.text() === 'Restore From Savepoint')
    ).toBeUndefined()
    wrapper.unmount()
  })

  test('hides savepoint restore when another pipeline returns an empty latestSavepoint object', async () => {
    vi.spyOn(JobsService, 'getCheckpointOverview').mockResolvedValue({
      jobId: '123456789',
      updatedAt: 1720000000123,
      pipelines: [
        {
          pipelineId: 1,
          counts: { triggered: 1, completed: 1, failed: 0, inProgress: 0, restored: 0 },
          latestSavepoint: {
            checkpointId: 11,
            checkpointType: 'savepoint',
            status: 'COMPLETED'
          }
        },
        {
          pipelineId: 2,
          counts: { triggered: 1, completed: 1, failed: 0, inProgress: 0, restored: 0 },
          latestSavepoint: {} as CheckpointInfo
        }
      ]
    })
    vi.spyOn(JobsService, 'getCheckpointHistory').mockResolvedValue([])

    const wrapper = mount(checkpoints, {
      props: {
        jobId: '123456789',
        jobStatus: 'FINISHED'
      },
      global: {
        plugins: [i18n]
      }
    })

    await flushPromises()
    expect(wrapper.text()).toContain('savepoint #11')
    expect(wrapper.text()).not.toContain('#undefined')
    expect(
      wrapper.findAll('button').find((button) => button.text() === 'Restore From Savepoint')
    ).toBeUndefined()
    wrapper.unmount()
  })
})
