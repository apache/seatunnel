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

import { describe, test, expect, vi, beforeEach, afterEach } from 'vitest'
import { flushPromises, mount } from '@vue/test-utils'
// import { createTestingPinia } from '@pinia/testing'
import { NDataTable, NDrawer, NPopconfirm } from 'naive-ui'
import { AxiosError } from 'axios'
import runningJobs from '@/views/jobs/running-jobs'
import jobOperations from '@/views/jobs/job-operations'
import { createApp } from 'vue'
import { createPinia, setActivePinia } from 'pinia'
import i18n from '@/locales'
import finishedJobs from '@/views/jobs/finished-jobs'
import { getFinishedJobs, JobsService, stopJob, submitJob } from '@/service/job'
import { get, post } from '@/service/service'
import type { JobPage, Job } from '@/service/job/types'

const routeState = vi.hoisted(() => ({
  query: {} as Record<string, string>,
  push: vi.fn()
}))

vi.mock('vue-router', () => ({
  useRoute: () => ({
    query: routeState.query
  }),
  useRouter: () => ({
    push: routeState.push
  })
}))

vi.mock('@/service/service', async (importOriginal) => ({
  ...(await importOriginal<typeof import('@/service/service')>()),
  get: vi.fn(),
  post: vi.fn(),
  isRequestOutcomeUnknown: () => false
}))

describe('jobs', () => {
  const app = createApp({})
  beforeEach(() => {
    const pinia = createPinia()
    app.use(pinia)
    setActivePinia(createPinia())
    routeState.query = {}
    routeState.push.mockReset()
  })
  afterEach(() => {
    vi.restoreAllMocks()
  })
  test('Running Jobs component', async () => {
    const mockData = {
      data: [
        {
          jobId: '888413907541032961',
          jobName: 'SeaTunnel_Job',
          jobStatus: 'RUNNING',
          errorMsg: '',
          createTime: '2024-09-17 21:19:41',
          finishTime: ''
        }
      ] as Job[],
      total: 1
    } as JobPage

    vi.spyOn(JobsService, 'getRunningJobs').mockResolvedValue(mockData)
    const stopJobSpy = vi.spyOn(JobsService, 'stopJob').mockResolvedValue({
      jobId: '888413907541032961'
    })
    const wrapper = mount(runningJobs, {
      global: {
        // plugins: [createTestingPinia({ createSpy: vi.fn() }), i18n]
        plugins: [i18n]
      }
    })
    await flushPromises()
    expect(wrapper.text()).toContain('Running Jobs')
    expect(wrapper.text()).toContain('Stop')
    expect(wrapper.text()).toContain('Savepoint')
    expect(wrapper.text()).toContain('Cancel')
    const confirmations = wrapper.findAllComponents(NPopconfirm)
    expect(confirmations).toHaveLength(3)
    const clickConfirmation = async (index: number) => {
      const onPositiveClick = confirmations[index].props('onPositiveClick') as (
        event: MouseEvent
      ) => Promise<void> | void
      await onPositiveClick(new MouseEvent('click'))
    }
    await clickConfirmation(0)
    expect(stopJobSpy).toHaveBeenCalledWith({
      jobId: '888413907541032961',
      isStopWithSavePoint: false,
      force: false
    })
    await clickConfirmation(1)
    expect(stopJobSpy).toHaveBeenCalledWith({
      jobId: '888413907541032961',
      isStopWithSavePoint: true,
      force: false
    })
    await clickConfirmation(2)
    expect(stopJobSpy).toHaveBeenCalledWith({
      jobId: '888413907541032961',
      isStopWithSavePoint: false,
      force: true
    })
    wrapper.unmount()
  })
  test('Running Jobs does not restart polling when a job action completes after unmount', async () => {
    vi.useFakeTimers()
    try {
      vi.spyOn(JobsService, 'getRunningJobs').mockResolvedValue({
        data: [
          {
            jobId: '888413907541032961',
            jobName: 'SeaTunnel_Job',
            jobStatus: 'RUNNING',
            errorMsg: '',
            createTime: '2024-09-17 21:19:41',
            finishTime: ''
          }
        ] as Job[],
        total: 1
      } as JobPage)
      let resolveStop!: (value: Awaited<ReturnType<typeof JobsService.stopJob>>) => void
      vi.spyOn(JobsService, 'stopJob').mockImplementation(
        () =>
          new Promise<Awaited<ReturnType<typeof JobsService.stopJob>>>((resolve) => {
            resolveStop = resolve
          })
      )
      const wrapper = mount(runningJobs, { global: { plugins: [i18n] } })
      await flushPromises()
      expect(JobsService.getRunningJobs).toHaveBeenCalledTimes(1)
      const confirmations = wrapper.findAllComponents(NPopconfirm)
      const onPositiveClick = confirmations[0].props('onPositiveClick') as (
        event: MouseEvent
      ) => Promise<void>
      const pendingAction = onPositiveClick(new MouseEvent('click'))
      // Navigate away while the stop request is still pending, then let it succeed.
      wrapper.unmount()
      resolveStop({ jobId: '888413907541032961' })
      await pendingAction
      await flushPromises()
      await vi.advanceTimersByTimeAsync(15_000)
      // The success continuation must neither refetch nor re-arm the five second polling loop.
      expect(JobsService.getRunningJobs).toHaveBeenCalledTimes(1)
    } finally {
      vi.useRealTimers()
    }
  })
  test('Finished Jobs component', async () => {
    const mockData = {
      data: [
        {
          jobId: '888413907541032961',
          jobName: 'SeaTunnel_Job',
          jobStatus: 'FINISHED',
          errorMsg: '',
          createTime: '2024-09-17 21:19:41',
          finishTime: '2024-09-17 21:19:44'
        }
      ] as Job[],
      total: 1
    } as JobPage

    vi.spyOn(JobsService, 'getFinishedJobs').mockResolvedValue(mockData)

    const wrapper = mount(finishedJobs, {
      global: {
        // plugins: [createTestingPinia({ createSpy: vi.fn() }), i18n]
        plugins: [i18n]
      }
    })
    expect(JobsService.getFinishedJobs).toHaveBeenCalledTimes(1)
    expect(JobsService.getFinishedJobs).toHaveBeenCalledWith(1, 10)
    await flushPromises()
    expect(wrapper.text()).toContain('SeaTunnel_Job')
    wrapper.unmount()
  })
  test('Finished Jobs keeps a single polling timer across pagination changes and stops on unmount', async () => {
    vi.useFakeTimers()
    try {
      const getFinishedJobsSpy = vi
        .spyOn(JobsService, 'getFinishedJobs')
        .mockImplementation(async (page, pageSize) => ({
          data: [
            {
              jobId: `${page}-${pageSize}`,
              jobName: `Finished_Job_P${page}_S${pageSize}`,
              jobStatus: 'FINISHED',
              errorMsg: '',
              createTime: '2024-09-17 21:19:41',
              finishTime: '2024-09-17 21:19:44'
            }
          ] as Job[],
          total: 100
        }))

      const wrapper = mount(finishedJobs, { global: { plugins: [i18n] } })
      await flushPromises()
      expect(getFinishedJobsSpy).toHaveBeenCalledTimes(1)
      expect(getFinishedJobsSpy).toHaveBeenLastCalledWith(1, 10)

      const getPagination = () =>
        wrapper.getComponent(NDataTable).props('pagination') as {
          itemCount?: number
          onUpdatePage?: (page: number) => void
          onUpdatePageSize?: (pageSize: number) => void
        }

      getPagination().onUpdatePage?.(2)
      await flushPromises()
      getPagination().onUpdatePage?.(3)
      await flushPromises()
      getPagination().onUpdatePageSize?.(20)
      await flushPromises()

      expect(getFinishedJobsSpy).toHaveBeenCalledTimes(4)
      expect(getFinishedJobsSpy).toHaveBeenLastCalledWith(1, 20)
      expect(wrapper.text()).toContain('Finished_Job_P1_S20')

      // Only one polling loop should remain active after multiple pagination updates.
      await vi.advanceTimersByTimeAsync(5_000)
      expect(getFinishedJobsSpy).toHaveBeenCalledTimes(5)
      expect(getFinishedJobsSpy).toHaveBeenLastCalledWith(1, 20)

      await vi.advanceTimersByTimeAsync(5_000)
      expect(getFinishedJobsSpy).toHaveBeenCalledTimes(6)
      expect(getFinishedJobsSpy).toHaveBeenLastCalledWith(1, 20)

      wrapper.unmount()
      await vi.advanceTimersByTimeAsync(15_000)
      expect(getFinishedJobsSpy).toHaveBeenCalledTimes(6)
    } finally {
      vi.useRealTimers()
    }
  })
  test('Finished Jobs warns on a failed page change until polling recovers and ignores late errors', async () => {
    vi.useFakeTimers()
    try {
      const job = (name: string) => ({ jobId: name, jobName: name, jobStatus: 'FINISHED' }) as Job
      let rejectPageTwo!: (error: Error) => void
      const getJobs = vi
        .spyOn(JobsService, 'getFinishedJobs')
        .mockResolvedValueOnce({ data: [job('First page')], total: 30 })
        .mockImplementationOnce(
          () =>
            new Promise<JobPage>((_, reject) => {
              rejectPageTwo = reject
            })
        )
        .mockRejectedValueOnce(new Error('Page three unavailable'))
        .mockResolvedValue({ data: [job('Third page')], total: 25 })

      const wrapper = mount(finishedJobs, { global: { plugins: [i18n] } })
      await flushPromises()
      const pagination = () =>
        wrapper.getComponent(NDataTable).props('pagination') as {
          itemCount: number
          onUpdatePage: (page: number) => void
        }
      pagination().onUpdatePage(2)
      pagination().onUpdatePage(3)
      await flushPromises()
      expect(wrapper.text()).toContain('Failed to load this page')
      expect(wrapper.text()).toContain('First page')
      expect(pagination().itemCount).toBe(30)

      await vi.advanceTimersByTimeAsync(5_000)
      expect(getJobs).toHaveBeenLastCalledWith(3, 10)
      expect(wrapper.text()).not.toContain('Failed to load this page')
      expect(wrapper.text()).toContain('Third page')
      expect(pagination().itemCount).toBe(25)

      rejectPageTwo(new Error('Late request error'))
      await flushPromises()
      expect(wrapper.text()).not.toContain('Failed to load this page')
      await vi.advanceTimersByTimeAsync(5_000)
      expect(getJobs).toHaveBeenCalledTimes(5)
      wrapper.unmount()
    } finally {
      vi.useRealTimers()
    }
  })
  test('Finished Jobs ignores stale responses and does not re-arm polling after unmount', async () => {
    vi.useFakeTimers()
    try {
      const pendingResolvers: Array<(value: JobPage) => void> = []
      const getFinishedJobsSpy = vi.spyOn(JobsService, 'getFinishedJobs').mockImplementation(
        () =>
          new Promise<JobPage>((resolve) => {
            pendingResolvers.push(resolve)
          })
      )

      const wrapper = mount(finishedJobs, { global: { plugins: [i18n] } })
      expect(getFinishedJobsSpy).toHaveBeenCalledTimes(1)
      expect(getFinishedJobsSpy).toHaveBeenLastCalledWith(1, 10)

      const getPagination = () =>
        wrapper.getComponent(NDataTable).props('pagination') as {
          itemCount?: number
          onUpdatePage?: (page: number) => void
        }
      getPagination().onUpdatePage?.(2)
      expect(getFinishedJobsSpy).toHaveBeenCalledTimes(2)
      expect(getFinishedJobsSpy).toHaveBeenLastCalledWith(2, 10)

      // Resolve page 2 before the earlier page 1 request settles.
      pendingResolvers[1]({
        data: [
          {
            jobId: '2',
            jobName: 'Finished_Job_Page_2',
            jobStatus: 'FINISHED',
            errorMsg: '',
            createTime: '2024-09-17 21:19:41',
            finishTime: '2024-09-17 21:19:44'
          }
        ] as Job[],
        total: 25
      })
      await flushPromises()
      expect(wrapper.text()).toContain('Finished_Job_Page_2')

      // The slower page 1 response must neither overwrite page 2 data nor schedule another timer.
      pendingResolvers[0]({
        data: [
          {
            jobId: '1',
            jobName: 'Finished_Job_Page_1',
            jobStatus: 'FINISHED',
            errorMsg: '',
            createTime: '2024-09-17 21:19:41',
            finishTime: '2024-09-17 21:19:44'
          }
        ] as Job[],
        total: 10
      })
      await flushPromises()
      expect(wrapper.text()).toContain('Finished_Job_Page_2')
      expect(wrapper.text()).not.toContain('Finished_Job_Page_1')
      expect(getPagination().itemCount).toBe(25)

      await vi.advanceTimersByTimeAsync(5_000)
      expect(getFinishedJobsSpy).toHaveBeenCalledTimes(3)
      expect(getFinishedJobsSpy).toHaveBeenLastCalledWith(2, 10)

      // Unmount while the third request is still in flight, then let it resolve.
      wrapper.unmount()
      pendingResolvers[2]({
        data: [],
        total: 0
      })
      await flushPromises()
      await vi.advanceTimersByTimeAsync(15_000)
      expect(getFinishedJobsSpy).toHaveBeenCalledTimes(3)
    } finally {
      vi.useRealTimers()
    }
  })
  test('Job Operations opens on demand and keeps the draft when closed', async () => {
    const wrapper = mount(jobOperations, {
      global: { plugins: [i18n], stubs: { teleport: true } }
    })
    const drawer = wrapper.getComponent(NDrawer)
    const openButton = wrapper.get('button[aria-expanded]')
    expect(drawer.props('show')).toBe(false)
    await openButton.trigger('click')
    expect(drawer.props('show')).toBe(true)
    expect(drawer.text()).toContain(
      'This submits a job run without saving a reusable job definition. Keep the original configuration for future submissions.'
    )
    await wrapper.get('textarea').setValue('env { job.mode = "BATCH" }')
    await wrapper.get('[aria-label="close"]').trigger('click')
    expect(drawer.props('show')).toBe(false)
    await openButton.trigger('click')
    expect(wrapper.get('textarea').element.value).toBe('env { job.mode = "BATCH" }')
    wrapper.unmount()
  })

  test('Job Operations opens automatically and preserves the checkpoint source ID', async () => {
    routeState.query = {
      restoreMode: 'CHECKPOINT',
      restoreSourceJobId: '888413907541032961'
    }
    const submitJobSpy = vi.spyOn(JobsService, 'submitJob').mockResolvedValue({
      jobId: '888413907541032961',
      jobName: 'SeaTunnel_Job'
    })
    const wrapper = mount(jobOperations, {
      global: {
        plugins: [i18n],
        stubs: { teleport: true }
      }
    })

    await flushPromises()
    expect(wrapper.getComponent(NDrawer).props('show')).toBe(true)
    expect(wrapper.text()).toContain('Submit Job')
    expect(wrapper.text()).toContain('Config Text')
    expect(wrapper.text()).toContain('Config File')
    expect(wrapper.text()).toContain('Restore Source Job ID')
    await wrapper.find('textarea').setValue('env { job.mode = "BATCH" }')
    const submitButton = wrapper.findAll('button').find((button) => button.text() === 'Submit')
    expect(submitButton).toBeTruthy()
    await submitButton?.trigger('click')
    const submitConfirmation = wrapper.findAllComponents(NPopconfirm)[0]
    const onPositiveClick = submitConfirmation.props('onPositiveClick') as (
      event: MouseEvent
    ) => Promise<void>
    await onPositiveClick(new MouseEvent('click'))
    await flushPromises()
    expect(submitJobSpy).toHaveBeenCalledWith({
      config: 'env { job.mode = "BATCH" }',
      format: 'hocon',
      jobName: '',
      restoreMode: 'CHECKPOINT',
      restoreSourceJobId: '888413907541032961'
    })
    wrapper.unmount()
  })

  test('Job Operations shows the engine failure message when a restore is refused', async () => {
    routeState.query = {
      restoreMode: 'CHECKPOINT',
      restoreSourceJobId: '42'
    }
    const refusal = new AxiosError('Request failed with status code 400', 'ERR_BAD_REQUEST')
    refusal.response = {
      status: 400,
      statusText: 'Bad Request',
      headers: {},
      config: {} as never,
      data: {
        status: 'fail',
        message:
          'restoreSourceJobId=42 is still RUNNING; stop or cancel the source job before restoring from its checkpoint state'
      }
    }
    vi.spyOn(JobsService, 'submitJob').mockRejectedValue(refusal)
    const wrapper = mount(jobOperations, {
      global: {
        plugins: [i18n],
        stubs: { teleport: true }
      }
    })
    await flushPromises()
    await wrapper.find('textarea').setValue('env { job.mode = "STREAMING" }')
    const submitButton = wrapper.findAll('button').find((button) => button.text() === 'Submit')
    await submitButton?.trigger('click')
    const onPositiveClick = wrapper.findAllComponents(NPopconfirm)[0].props('onPositiveClick') as (
      event: MouseEvent
    ) => Promise<void>
    await onPositiveClick(new MouseEvent('click'))
    await flushPromises()
    expect(wrapper.text()).toContain('Failed to submit job.')
    expect(wrapper.text()).toContain('restoreSourceJobId=42 is still RUNNING')
    expect(wrapper.text()).not.toContain('The submit result is unknown')
    wrapper.unmount()
  })
  test('Finished Jobs service requests all terminal jobs by default', () => {
    const getMock = vi.mocked(get)
    getMock.mockClear()

    getFinishedJobs(1, 10)

    expect(getMock).toHaveBeenCalledWith('/finished-jobs', { page: 1, rows: 10 })
  })

  test('job operations preserve the selected restore source without a client timeout', () => {
    const postMock = vi.mocked(post)
    postMock.mockClear()

    submitJob({
      config: 'env { job.mode = "BATCH" }',
      format: 'hocon',
      restoreMode: 'CHECKPOINT',
      restoreSourceJobId: '888413907541032961'
    })
    stopJob({
      jobId: '888413907541032961',
      isStopWithSavePoint: true
    })

    expect(postMock).toHaveBeenNthCalledWith(
      1,
      '/submit-job',
      'env { job.mode = "BATCH" }',
      expect.objectContaining({
        timeout: 0,
        params: expect.objectContaining({
          restoreMode: 'CHECKPOINT',
          restoreSourceJobId: '888413907541032961'
        })
      })
    )
    expect(postMock).toHaveBeenNthCalledWith(
      2,
      '/stop-job',
      expect.objectContaining({
        jobId: '888413907541032961',
        isStopWithSavePoint: true
      }),
      { timeout: 0 }
    )
  })
})
