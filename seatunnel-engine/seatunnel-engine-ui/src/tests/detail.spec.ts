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
import { createApp, h } from 'vue'
import { createPinia, setActivePinia } from 'pinia'
import { NMessageProvider } from 'naive-ui'
import i18n from '@/locales'
import detail from '@/views/jobs/detail'
import { getJobInfo } from '@/service/job'
import type { Job } from '@/service/job/types'

const { warningSpy } = vi.hoisted(() => ({ warningSpy: vi.fn() }))

vi.mock('naive-ui', async (importOriginal) => {
  const actual = await importOriginal<typeof import('naive-ui')>()
  return {
    ...actual,
    useMessage: () => ({
      warning: warningSpy,
      error: vi.fn(),
      success: vi.fn(),
      info: vi.fn()
    })
  }
})

vi.mock('@/service/job', () => ({
  getJobInfo: vi.fn(),
  getRunningJobInfo: vi.fn(),
  JobsService: {
    getCheckpointOverview: vi.fn().mockResolvedValue({
      jobId: '123456789',
      updatedAt: 0,
      pipelines: []
    }),
    getCheckpointHistory: vi.fn().mockResolvedValue([])
  }
}))

vi.mock('vue-router', () => ({
  useRoute: () => ({ params: { jobId: '123456789' } }),
  useRouter: () => ({ push: vi.fn() })
}))

vi.mock('@/components/directed-acyclic-graph', () => ({
  default: { template: '<div></div>' }
}))

vi.mock('@/components/live-metrics-chart', () => ({
  default: { template: '<div></div>' }
}))

vi.mock('@/components/live-metrics-chart/board', () => ({
  default: { template: '<div></div>' }
}))

vi.mock('@/service/realtime-metrics', async () => {
  const actual = await vi.importActual<typeof import('@/service/realtime-metrics')>(
    '@/service/realtime-metrics'
  )
  return {
    ...actual,
    fetchJobRealtimeMetrics: vi.fn().mockResolvedValue({
      edges: { bucketMs: 5000, fromMs: 0, toMs: 0, edges: [] },
      vertices: { bucketMs: 5000, fromMs: 0, toMs: 0, vertices: [] },
      windowMs: actual.REALTIME_WINDOW_MS_DEFAULT
    })
  }
})

describe('detail', () => {
  const app = createApp({})
  beforeEach(() => {
    const pinia = createPinia()
    app.use(pinia)
    setActivePinia(createPinia())
  })

  afterEach(() => {
    vi.useRealTimers()
  })

  test('should not display NaN when tablePaths does not match metrics keys', async () => {
    const mockJob = {
      jobId: '123456789',
      jobName: 'Oracle-CDC-Test',
      jobStatus: 'FINISHED',
      errorMsg: '',
      createTime: '2026-05-21 10:00:00',
      finishTime: '2026-05-21 11:00:00',
      metrics: {
        SourceReceivedBytes: '119028',
        SourceReceivedBytesPerSeconds: '1024',
        SourceReceivedCount: '141',
        SourceReceivedQPS: '10',
        SinkWriteBytes: '98304',
        SinkWriteBytesPerSeconds: '512',
        SinkWriteCount: '138',
        SinkWriteQPS: '9',
        TableSourceReceivedBytes: { 'Source[0].fake': '119028' },
        TableSourceReceivedCount: { 'Source[0].fake': '141' },
        TableSourceReceivedQPS: { 'Source[0].fake': '10' },
        TableSourceReceivedBytesPerSeconds: { 'Source[0].fake': '1024' },
        TableSinkWriteBytes: { 'Sink[0].fake': '98304' },
        TableSinkWriteCount: { 'Sink[0].fake': '138' },
        TableSinkWriteQPS: { 'Sink[0].fake': '9' },
        TableSinkWriteBytesPerSeconds: { 'Sink[0].fake': '512' }
      },
      jobDag: {
        jobId: '123456789',
        pipelineEdges: {},
        vertexInfoMap: [
          {
            vertexId: 1,
            type: 'source',
            vertexName: 'pipeline-1 [Source[0]-FakeSource]',
            tablePaths: ['fake']
          },
          {
            vertexId: 2,
            type: 'sink',
            vertexName: 'pipeline-1 [Sink[0]-FakeSink]',
            tablePaths: ['fake']
          }
        ]
      },
      pluginJarsUrls: []
    } as unknown as Job

    vi.mocked(getJobInfo).mockResolvedValue(mockJob)

    const pinia = createPinia()
    setActivePinia(pinia)
    const wrapper = mount(
      {
        setup() {
          return () => h(NMessageProvider, null, { default: () => h(detail) })
        }
      },
      {
        global: {
          plugins: [i18n, pinia]
        }
      }
    )

    await flushPromises()

    expect(wrapper.text()).toContain('Oracle-CDC-Test')

    expect(wrapper.text()).not.toContain('NaN')
  })

  test('should compute the duration from the server epoch millis', async () => {
    vi.useFakeTimers()
    const createdAt = new Date(2026, 4, 21, 12, 0, 0).getTime()
    vi.setSystemTime(createdAt + 65_000)
    vi.mocked(getJobInfo).mockClear()
    const runningJob = {
      jobId: '123456789',
      jobName: 'Timezone Aware',
      jobStatus: 'RUNNING',
      errorMsg: '',
      // A zone-less wall clock that is deliberately far away from createdAt, so parsing it
      // in the browser instead of using the epoch millis would produce a huge duration.
      createTime: '2026-05-21 03:00:00',
      createTimeMillis: createdAt,
      metrics: {},
      jobDag: { jobId: '123456789', pipelineEdges: {}, vertexInfoMap: [] },
      pluginJarsUrls: []
    } as unknown as Job
    vi.mocked(getJobInfo).mockResolvedValue(runningJob)

    const pinia = createPinia()
    setActivePinia(pinia)
    const wrapper = mount(
      {
        setup() {
          return () => h(NMessageProvider, null, { default: () => h(detail) })
        }
      },
      {
        global: {
          plugins: [i18n, pinia]
        }
      }
    )

    await flushPromises()

    // Compare the Duration field itself: a substring match in the whole page also accepts the
    // 9h 1m 5s that the old createTime parsing produces, so it would not catch the regression.
    expect(wrapper.get('[data-testid="job-duration"]').text()).toBe('1m 5s')
  })

  test('should keep the recorded interval for a finished job reopened later', async () => {
    vi.useFakeTimers()
    const createdAt = new Date(2026, 4, 21, 12, 0, 0)
    const finishAt = createdAt.getTime() + 65_000
    // Reopen the job one day later: measuring against the browser clock would report 24h 1m 5s.
    vi.setSystemTime(new Date(finishAt + 24 * 60 * 60 * 1000))
    vi.mocked(getJobInfo).mockClear()
    const finishedJob = {
      jobId: '123456789',
      jobName: 'Terminal Duration',
      jobStatus: 'FINISHED',
      errorMsg: '',
      createTime: '2026-05-21 03:00:00',
      finishTime: '2026-05-21 03:01:05',
      createTimeMillis: createdAt.getTime(),
      finishTimeMillis: finishAt,
      metrics: {},
      jobDag: { jobId: '123456789', pipelineEdges: {}, vertexInfoMap: [] },
      pluginJarsUrls: []
    } as unknown as Job
    vi.mocked(getJobInfo).mockResolvedValue(finishedJob)

    const pinia = createPinia()
    setActivePinia(pinia)
    const wrapper = mount(
      {
        setup() {
          return () => h(NMessageProvider, null, { default: () => h(detail) })
        }
      },
      {
        global: {
          plugins: [i18n, pinia]
        }
      }
    )

    await flushPromises()

    expect(wrapper.get('[data-testid="job-duration"]').text()).toBe('1m 5s')
    // The terminal response carries the recorded finish instant itself, so the duration is
    // rendered from the first response and no archive re-fetch is scheduled.
    expect(getJobInfo).toHaveBeenCalledTimes(1)
    await vi.advanceTimersByTimeAsync(10_000)
    expect(getJobInfo).toHaveBeenCalledTimes(1)
  })

  test('renders a finished job from the live record without waiting for the archive', async () => {
    vi.useFakeTimers()
    const createdAt = new Date(2026, 4, 21, 12, 0, 0).getTime()
    vi.setSystemTime(createdAt + 3_600_000)
    // The server keeps serving the live record of a finished job for the retention interval
    // (60s by default), and the page only retries the archive a few times. The duration has to
    // come from that live record instead of appearing blank until the archive takes over.
    vi.mocked(getJobInfo)
      .mockReset()
      .mockResolvedValue({
        jobId: '123456789',
        jobName: 'Live terminal record',
        jobStatus: 'FINISHED',
        createTime: '2026-05-21 12:00:00',
        createTimeMillis: createdAt,
        finishTimeMillis: createdAt + 65_000,
        metrics: {},
        jobDag: { jobId: '123456789', pipelineEdges: {}, vertexInfoMap: [] },
        pluginJarsUrls: []
      } as unknown as Job)

    const wrapper = mount(detail, { global: { plugins: [i18n, createPinia()] } })
    try {
      await flushPromises()
      expect(wrapper.get('[data-testid="job-duration"]').text()).toBe('1m 5s')

      await vi.advanceTimersByTimeAsync(60_000)
      expect(wrapper.get('[data-testid="job-duration"]').text()).toBe('1m 5s')
      expect(getJobInfo).toHaveBeenCalledTimes(1)
    } finally {
      wrapper.unmount()
    }
  })

  test.each(['epoch', 'legacy'] as const)(
    'uses the archived %s finish time after a terminal response without one',
    async (format) => {
      vi.useFakeTimers()
      const createdAt = new Date(2026, 4, 21, 12, 0, 0).getTime()
      vi.setSystemTime(createdAt + 120_000)
      const terminalJob = {
        jobId: '123456789',
        jobName: 'Pending archive',
        jobStatus: 'FINISHED',
        errorMsg: '',
        createTime: '2026-05-21 12:00:00',
        ...(format === 'epoch' ? { createTimeMillis: createdAt } : {}),
        metrics: {},
        jobDag: { jobId: '123456789', pipelineEdges: {}, vertexInfoMap: [] },
        pluginJarsUrls: []
      } as unknown as Job
      const archivedJob: Job = {
        ...terminalJob,
        ...(format === 'epoch'
          ? { finishTimeMillis: createdAt + 65_000 }
          : { finishTime: '2026-05-21 12:01:05' })
      }
      vi.mocked(getJobInfo)
        .mockReset()
        .mockResolvedValueOnce(terminalJob)
        .mockResolvedValueOnce(terminalJob)
        .mockResolvedValue(archivedJob)

      const wrapper = mount(detail, { global: { plugins: [i18n, createPinia()] } })
      try {
        await flushPromises()
        await vi.advanceTimersByTimeAsync(10_000)
        expect(getJobInfo).toHaveBeenCalledTimes(3)
        expect(wrapper.get('[data-testid="job-duration"]').text()).toBe('1m 5s')

        await vi.advanceTimersByTimeAsync(10_000)
        expect(getJobInfo).toHaveBeenCalledTimes(3)
        expect(wrapper.get('[data-testid="job-duration"]').text()).toBe('1m 5s')
      } finally {
        wrapper.unmount()
      }
    }
  )

  test.each(['request error', 'missing', 'status-less', 'running'] as const)(
    'recovers the archived finish time after a %s refresh',
    async (failure) => {
      vi.useFakeTimers()
      const createdAt = new Date(2026, 4, 21, 12, 0, 0).getTime()
      const terminalJob = {
        jobId: '123456789',
        jobName: 'Pending archive',
        jobStatus: 'FINISHED',
        createTimeMillis: createdAt,
        metrics: {},
        jobDag: { jobId: '123456789', pipelineEdges: {}, vertexInfoMap: [] },
        pluginJarsUrls: []
      } as unknown as Job
      const archivedJob = { ...terminalJob, finishTimeMillis: createdAt + 65_000 }
      const refresh = vi.mocked(getJobInfo).mockReset().mockResolvedValueOnce(terminalJob)
      if (failure === 'request error') {
        refresh.mockRejectedValueOnce(new Error('archive temporarily unavailable'))
      } else {
        refresh.mockResolvedValueOnce({
          ...terminalJob,
          found: failure === 'missing' ? false : undefined,
          jobStatus: failure === 'status-less' ? undefined : 'RUNNING'
        } as Job)
      }
      refresh.mockResolvedValue(archivedJob)

      const wrapper = mount(detail, { global: { plugins: [i18n, createPinia()] } })
      try {
        await flushPromises()
        await vi.advanceTimersByTimeAsync(5000)
        expect(getJobInfo).toHaveBeenCalledTimes(2)
        expect(wrapper.get('[data-testid="job-duration"]').text()).toBe('')

        await vi.advanceTimersByTimeAsync(5000)
        expect(getJobInfo).toHaveBeenCalledTimes(3)
        expect(wrapper.get('[data-testid="job-duration"]').text()).toBe('1m 5s')

        await vi.advanceTimersByTimeAsync(20_000)
        expect(getJobInfo).toHaveBeenCalledTimes(3)
      } finally {
        wrapper.unmount()
      }
    }
  )

  test('does not guess a duration or keep polling when a terminal job never reports its finish', async () => {
    vi.useFakeTimers()
    vi.mocked(getJobInfo)
      .mockReset()
      .mockResolvedValue({
        jobId: '123456789',
        jobName: 'Missing finish',
        jobStatus: 'FINISHED',
        createTime: '2026-05-21 12:00:00',
        finishTime: '',
        metrics: {},
        jobDag: { pipelineEdges: {}, vertexInfoMap: [] }
      } as unknown as Job)

    const wrapper = mount(detail, { global: { plugins: [i18n, createPinia()] } })
    try {
      await flushPromises()
      expect(wrapper.get('[data-testid="job-duration"]').text()).toBe('')
      await vi.advanceTimersByTimeAsync(60_000)
      expect(getJobInfo).toHaveBeenCalledTimes(4)
      expect(wrapper.get('[data-testid="job-duration"]').text()).toBe('')
    } finally {
      wrapper.unmount()
    }
  })

  test('should fall back to the createTime string when the server sends no epoch millis', async () => {
    vi.useFakeTimers()
    const createdAt = new Date(2026, 4, 21, 12, 0, 0)
    vi.setSystemTime(new Date(createdAt.getTime() + 65_000))
    vi.mocked(getJobInfo).mockClear()
    const runningJob = {
      jobId: '123456789',
      jobName: 'Legacy Server',
      jobStatus: 'RUNNING',
      errorMsg: '',
      createTime: '2026-05-21 12:00:00',
      metrics: {},
      jobDag: { jobId: '123456789', pipelineEdges: {}, vertexInfoMap: [] },
      pluginJarsUrls: []
    } as unknown as Job
    vi.mocked(getJobInfo).mockResolvedValue(runningJob)

    const pinia = createPinia()
    setActivePinia(pinia)
    const wrapper = mount(
      {
        setup() {
          return () => h(NMessageProvider, null, { default: () => h(detail) })
        }
      },
      {
        global: {
          plugins: [i18n, pinia]
        }
      }
    )

    await flushPromises()

    expect(wrapper.get('[data-testid="job-duration"]').text()).toBe('1m 5s')
  })

  test('should show a missing-job state and stop polling for found:false', async () => {
    vi.useFakeTimers()
    vi.mocked(getJobInfo).mockClear()
    vi.mocked(getJobInfo).mockResolvedValue({
      jobId: '123456789',
      found: false
    } as unknown as Job)

    const pinia = createPinia()
    setActivePinia(pinia)
    const wrapper = mount(
      {
        setup() {
          return () => h(NMessageProvider, null, { default: () => h(detail) })
        }
      },
      {
        global: {
          plugins: [i18n, pinia]
        }
      }
    )

    await flushPromises()

    expect(wrapper.text()).toContain('Job not found')
    expect(wrapper.text()).toContain('123456789')
    expect(wrapper.text()).not.toContain('Create Time')
    expect(getJobInfo).toHaveBeenCalledTimes(1)

    vi.advanceTimersByTime(6000)
    await flushPromises()

    expect(getJobInfo).toHaveBeenCalledTimes(1)
  })

  test('should treat two status-less responses from an older server as missing', async () => {
    vi.useFakeTimers()
    vi.mocked(getJobInfo).mockClear()
    vi.mocked(getJobInfo).mockResolvedValue({ jobId: '123456789' } as unknown as Job)

    const pinia = createPinia()
    setActivePinia(pinia)
    const wrapper = mount(
      {
        setup() {
          return () => h(NMessageProvider, null, { default: () => h(detail) })
        }
      },
      {
        global: {
          plugins: [i18n, pinia]
        }
      }
    )

    await flushPromises()
    expect(wrapper.text()).not.toContain('Job not found')

    vi.advanceTimersByTime(5000)
    await flushPromises()

    expect(getJobInfo).toHaveBeenCalledTimes(2)
    expect(wrapper.text()).toContain('Job not found')
  })

  test('should recover from one status-less response', async () => {
    vi.useFakeTimers()
    vi.mocked(getJobInfo).mockClear()
    vi.mocked(getJobInfo)
      .mockResolvedValueOnce({ jobId: '123456789' } as unknown as Job)
      .mockResolvedValueOnce({
        jobId: '123456789',
        jobName: 'Recovered',
        jobStatus: 'FINISHED',
        errorMsg: '',
        createTime: '2026-05-21 10:00:00',
        finishTime: '2026-05-21 11:00:00',
        metrics: {},
        jobDag: { jobId: '123456789', pipelineEdges: {}, vertexInfoMap: [] },
        pluginJarsUrls: []
      } as unknown as Job)

    const pinia = createPinia()
    setActivePinia(pinia)
    const wrapper = mount(
      {
        setup() {
          return () => h(NMessageProvider, null, { default: () => h(detail) })
        }
      },
      {
        global: {
          plugins: [i18n, pinia]
        }
      }
    )

    await flushPromises()
    expect(wrapper.text()).not.toContain('Job not found')

    vi.advanceTimersByTime(5000)
    await flushPromises()

    expect(getJobInfo).toHaveBeenCalledTimes(2)
    expect(wrapper.text()).toContain('Recovered')
  })

  test('should show an error result when getJobInfo rejects', async () => {
    vi.mocked(getJobInfo).mockRejectedValue(new Error('master unavailable'))

    const pinia = createPinia()
    setActivePinia(pinia)
    const wrapper = mount(
      {
        setup() {
          return () => h(NMessageProvider, null, { default: () => h(detail) })
        }
      },
      {
        global: {
          plugins: [i18n, pinia]
        }
      }
    )

    await flushPromises()

    expect(wrapper.text()).toContain('Could not load job')
    expect(wrapper.text()).toContain('master unavailable')
  })

  test('should keep the loaded job when a refresh is rejected', async () => {
    vi.useFakeTimers()
    vi.mocked(getJobInfo).mockClear()
    const runningJob = {
      jobId: '123456789',
      jobName: 'Still Here',
      jobStatus: 'RUNNING',
      errorMsg: '',
      createTime: '2026-05-21 10:00:00',
      metrics: {},
      jobDag: { jobId: '123456789', pipelineEdges: {}, vertexInfoMap: [] },
      pluginJarsUrls: []
    } as unknown as Job
    vi.mocked(getJobInfo)
      .mockResolvedValueOnce(runningJob)
      .mockRejectedValueOnce(new Error('temporary blip'))
      .mockResolvedValueOnce({ ...runningJob, jobName: 'Recovered' } as Job)

    const pinia = createPinia()
    setActivePinia(pinia)
    const wrapper = mount(
      {
        setup() {
          return () => h(NMessageProvider, null, { default: () => h(detail) })
        }
      },
      {
        global: {
          plugins: [i18n, pinia]
        }
      }
    )

    await flushPromises()
    expect(wrapper.text()).toContain('Still Here')

    vi.advanceTimersByTime(5000)
    await flushPromises()

    expect(getJobInfo).toHaveBeenCalledTimes(2)
    expect(wrapper.text()).toContain('Still Here')
    expect(wrapper.text()).not.toContain('Could not load job')

    vi.advanceTimersByTime(5000)
    await flushPromises()

    expect(getJobInfo).toHaveBeenCalledTimes(3)
    expect(wrapper.text()).toContain('Recovered')
  })

  test('should warn once per error streak and reset after a successful refresh', async () => {
    vi.useFakeTimers()
    warningSpy.mockClear()
    vi.mocked(getJobInfo).mockClear()
    const runningJob = {
      jobId: '123456789',
      jobName: 'Still Here',
      jobStatus: 'RUNNING',
      errorMsg: '',
      createTime: '2026-05-21 10:00:00',
      metrics: {},
      jobDag: { jobId: '123456789', pipelineEdges: {}, vertexInfoMap: [] },
      pluginJarsUrls: []
    } as unknown as Job
    vi.mocked(getJobInfo)
      .mockResolvedValueOnce(runningJob)
      .mockRejectedValueOnce(new Error('blip'))
      .mockRejectedValueOnce(new Error('blip'))
      .mockRejectedValueOnce(new Error('other blip'))
      .mockResolvedValueOnce({ ...runningJob, jobName: 'Recovered' } as Job)
      .mockRejectedValueOnce(new Error('blip'))

    const pinia = createPinia()
    setActivePinia(pinia)
    mount(
      {
        setup() {
          return () => h(NMessageProvider, null, { default: () => h(detail) })
        }
      },
      {
        global: {
          plugins: [i18n, pinia]
        }
      }
    )

    await flushPromises()
    expect(warningSpy).not.toHaveBeenCalled()

    vi.advanceTimersByTime(5000)
    await flushPromises()
    expect(warningSpy).toHaveBeenCalledTimes(1)

    vi.advanceTimersByTime(5000)
    await flushPromises()
    expect(warningSpy).toHaveBeenCalledTimes(1)

    vi.advanceTimersByTime(5000)
    await flushPromises()
    expect(warningSpy).toHaveBeenCalledTimes(2)

    vi.advanceTimersByTime(5000)
    await flushPromises()
    expect(warningSpy).toHaveBeenCalledTimes(2)

    vi.advanceTimersByTime(5000)
    await flushPromises()
    expect(warningSpy).toHaveBeenCalledTimes(3)
  })
})
