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
import { flushPromises, mount, type VueWrapper } from '@vue/test-utils'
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
  const created = Date.parse('2026-05-21T10:00:00Z')
  const finished = created + 125_000
  const runningJob = {
    jobId: '123456789',
    jobStatus: 'RUNNING',
    createTime: '2026-05-21 10:00:00',
    createTimeMillis: created,
    jobDag: { pipelineEdges: {}, vertexInfoMap: [] },
    metrics: {}
  } as unknown as Job
  const finishingJob = { ...runningJob, jobStatus: 'FINISHED' } as const
  const archivedJob = {
    ...finishingJob,
    finishTime: '2026-05-21 10:02:05',
    finishTimeMillis: finished
  }
  const mountDetail = () => mount(detail, { global: { plugins: [i18n, createPinia()] } })
  const getDuration = (wrapper: VueWrapper) => {
    const item = wrapper
      .findAll('.job-detail-meta-item')
      .find((item) => item.get('span').text() === `${i18n.global.t('detail.duration')}:`)
    return item?.get('.font-bold').text()
  }

  beforeEach(() => {
    const pinia = createPinia()
    app.use(pinia)
    setActivePinia(createPinia())
  })

  afterEach(() => {
    vi.useRealTimers()
  })

  describe.each([
    ['UTC', 0],
    ['Asia/Shanghai', -480],
    ['America/New_York', 240],
    ['Asia/Kathmandu', -345]
  ] as const)('job duration in %s', (zone, offset) => {
    beforeEach(() => {
      vi.stubEnv('TZ', zone)
      expect(new Date(created).getTimezoneOffset()).toBe(offset)
      vi.useFakeTimers()
    })

    afterEach(() => {
      vi.unstubAllEnvs()
    })

    const readDuration = async (
      status: 'RUNNING' | 'FINISHED',
      openedAt: number,
      createTime = '2026-05-21 10:00:00'
    ) => {
      vi.setSystemTime(openedAt)
      vi.mocked(getJobInfo).mockResolvedValue({
        ...(status === 'FINISHED' ? archivedJob : runningJob),
        createTime
      })
      const wrapper = mountDetail()
      try {
        await flushPromises()
        return getDuration(wrapper)
      } finally {
        wrapper.unmount()
      }
    }

    test.each([
      ['UTC', '2026-05-21 10:00:00'],
      ['America/New_York', '2026-05-21 06:00:00']
    ])('shows the elapsed time for a running job from a %s engine', async (_, createTime) => {
      expect(await readDuration('RUNNING', created + 69_000, createTime)).toBe('1m 9s')
    })

    test('shows the recorded duration when a finished job is reopened', async () => {
      expect(await readDuration('FINISHED', finished)).toBe('2m 5s')
      expect(await readDuration('FINISHED', finished + 86_400_000)).toBe('2m 5s')
    })
  })

  describe('terminal duration refresh', () => {
    beforeEach(() => {
      vi.useFakeTimers()
      vi.setSystemTime(finished - 2000)
      vi.mocked(getJobInfo)
        .mockReset()
        .mockResolvedValueOnce(runningJob)
        .mockResolvedValueOnce(finishingJob)
    })

    const pollUntilFinished = async (wrapper: VueWrapper) => {
      await flushPromises()
      expect(getDuration(wrapper)).toBe('2m 3s')
      await vi.advanceTimersByTimeAsync(5000)
      expect(getJobInfo).toHaveBeenCalledTimes(2)
      expect(getDuration(wrapper)).toBe('')
    }

    test.each([
      ['shows the recorded finish time', () => Promise.resolve(archivedJob), '2m 5s'],
      ['keeps the duration blank without a finish time', () => Promise.resolve(finishingJob), '']
    ] as const)('%s after one history refresh', async (_, getHistory, expected) => {
      vi.mocked(getJobInfo).mockImplementation(getHistory)
      const wrapper = mountDetail()
      try {
        await pollUntilFinished(wrapper)
        await vi.advanceTimersByTimeAsync(5000)
        expect(getJobInfo).toHaveBeenCalledTimes(3)
        expect(getDuration(wrapper)).toBe(expected)

        await vi.advanceTimersByTimeAsync(15_000)
        expect(getJobInfo).toHaveBeenCalledTimes(3)
        expect(getDuration(wrapper)).toBe(expected)
      } finally {
        wrapper.unmount()
      }
    })

    test.each([
      ['recovers the recorded duration', () => Promise.resolve(archivedJob), '2m 5s'],
      [
        'leaves the duration blank on another error',
        () => Promise.reject(new Error('offline')),
        ''
      ],
      ['ignores a stale running response', () => Promise.resolve(runningJob), '']
    ] as const)('%s after a failed history refresh', async (_, retry, expected) => {
      warningSpy.mockClear()
      vi.mocked(getJobInfo).mockRejectedValueOnce(new Error('offline')).mockImplementation(retry)
      const wrapper = mountDetail()
      try {
        await pollUntilFinished(wrapper)
        await vi.advanceTimersByTimeAsync(5000)
        expect(getJobInfo).toHaveBeenCalledTimes(3)
        expect(getDuration(wrapper)).toBe('')

        await vi.advanceTimersByTimeAsync(5000)
        expect(getJobInfo).toHaveBeenCalledTimes(4)
        expect(getDuration(wrapper)).toBe(expected)
        expect(warningSpy).toHaveBeenCalledTimes(1)

        await vi.advanceTimersByTimeAsync(15_000)
        expect(getJobInfo).toHaveBeenCalledTimes(4)
        expect(getDuration(wrapper)).toBe(expected)
      } finally {
        wrapper.unmount()
      }
    })

    test('cancels the pending history refresh on unmount', async () => {
      vi.mocked(getJobInfo).mockResolvedValue(archivedJob)
      const wrapper = mountDetail()
      try {
        await pollUntilFinished(wrapper)
      } finally {
        wrapper.unmount()
      }
      await vi.advanceTimersByTimeAsync(5000)
      expect(getJobInfo).toHaveBeenCalledTimes(2)
    })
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
    expect(getDuration(wrapper)).toBe('1h 0s')
    await vi.advanceTimersByTimeAsync(5000)
    expect(getJobInfo).toHaveBeenCalledTimes(2)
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
