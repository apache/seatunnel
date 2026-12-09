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
import i18n from '@/locales'
import operations from '@/views/operations'
import { operationsService } from '@/service/operations'
import { managerService } from '@/service/manager'
import type { Monitor } from '@/service/manager/types'
import { overviewService } from '@/service/overview'
import type { Overview } from '@/service/overview/types'

const overview: Overview = {
  projectVersion: '3.1.0',
  gitCommitAbbrev: 'test',
  totalSlot: '12',
  unassignedSlot: '6',
  workers: '2',
  runningJobs: '4',
  pendingJobs: '2',
  finishedJobs: '0',
  failedJobs: '0',
  cancelledJobs: '0'
}

describe('operations', () => {
  beforeEach(() => {
    vi.spyOn(overviewService, 'getOverview').mockResolvedValue(overview)
    vi.spyOn(managerService, 'getMonitors').mockResolvedValue([
      {
        host: 'node-a',
        port: '5801',
        isMaster: 'true',
        'load.process': '0.00%',
        'heap.memory.used': '256M',
        'heap.memory.max': '512M',
        'heap.memory.used/max': '50.0%',
        'operations.pending.invocations.count': '7',
        'executor.q.operations.size': '4',
        'thread.count': '55'
      } as Monitor,
      { host: 'node-b', port: '5801', error: 'timeout' } as Monitor
    ])
    vi.spyOn(managerService, 'getWorkerResources').mockResolvedValue({
      available: true,
      collectedAt: 1,
      workers: [
        { address: 'node-A:5801', dynamicSlot: false, usedSlots: 2, totalSlots: 8 },
        { address: 'node-b:5801', dynamicSlot: true, usedSlots: 4, totalSlots: 4 }
      ]
    })
  })

  afterEach(() => {
    vi.restoreAllMocks()
  })

  test('Operations component', async () => {
    const optionRules = vi.spyOn(operationsService, 'getOptionRules').mockResolvedValue({
      engineType: 'seatunnel',
      pluginType: 'source',
      pluginName: 'FakeSource',
      optionRule: {
        optionalOptions: [
          {
            key: 'row.num',
            type: 'java.lang.Integer',
            defaultValue: 5,
            description: 'row count',
            fallbackKeys: ['rows'],
            optionValues: [1, 5, 10]
          }
        ],
        requiredOptions: [],
        conditionRules: [
          {
            expression: 'format = json',
            expressionTree: {
              condition: 'format = json'
            },
            optionRule: {
              optionalOptions: [],
              requiredOptions: [
                {
                  ruleType: 'ABSOLUTELY_REQUIRED',
                  options: [
                    {
                      key: 'schema',
                      type: 'java.lang.String',
                      description: 'schema'
                    }
                  ]
                }
              ]
            }
          }
        ],
        valueConstraints: [
          {
            expression: 'row.num > 0',
            conditionTree: {
              option: {
                key: 'row.num',
                type: 'java.lang.Integer'
              },
              expectValue: 0,
              compareOperator: '>'
            }
          }
        ]
      }
    })
    vi.spyOn(operationsService, 'getHttpServiceStatus').mockResolvedValue({
      httpEnabled: true,
      httpsEnabled: false,
      configuredHttpPort: 5801,
      configuredHttpsPort: 58443,
      httpPort: 8080,
      httpsPort: 8443,
      contextPath: '',
      dynamicPortEnabled: false,
      portRange: 100,
      basicAuthEnabled: false,
      mutualTlsEnabled: false
    })

    const wrapper = mount(operations, {
      global: {
        plugins: [i18n]
      }
    })

    await flushPromises()
    expect(optionRules).not.toHaveBeenCalled()
    const diagnostics = wrapper.findAll('.n-tabs-tab').find((tab) => tab.text() === 'Diagnostics')
    expect(diagnostics).toBeDefined()
    await diagnostics?.trigger('click')
    await flushPromises()
    expect(wrapper.text()).toContain('Connector Option Rules')
    expect(wrapper.text()).toContain('HTTP Service Status')
    expect(wrapper.text()).toContain('row.num')
    expect(wrapper.text()).toContain('rows')
    expect(wrapper.text()).toContain('1, 5, 10')
    expect(wrapper.text()).toContain('Condition Rules')
    expect(wrapper.text()).toContain('format = json')
    expect(wrapper.text()).toContain('schema')
    expect(wrapper.text()).toContain('Expression Tree')
    expect(wrapper.text()).toContain('Value Constraints')
    expect(wrapper.text()).toContain('row.num > 0')
    wrapper.unmount()
  })

  test('shows live samples and keeps dynamic slots separate from fixed capacity', async () => {
    const wrapper = mount(operations, { global: { plugins: [i18n] } })
    await flushPromises()
    const summary = Object.fromEntries(
      wrapper.findAll('dl > div').map((el) => [el.get('dt').text(), el.get('dd').text()])
    )
    expect(summary).toMatchObject({
      'Nodes reporting': '1 / 2',
      'Active master': 'node-a:5801',
      'Running jobs': '4',
      'Pending jobs': '2',
      'Fixed slots used / capacity': '2 / 8',
      'Dynamic slots in use': '4',
      'Highest reported heap usage': '50%',
      'Most pending calls on one node': '7'
    })
    const nodes = wrapper.findAll('tbody tr')
    expect(nodes).toHaveLength(2)
    expect(nodes[0].findAll('td').map((cell) => cell.text())).toEqual([
      'node-a:5801',
      'Reported',
      '0%',
      '256M / 512M',
      '2 / 8',
      '7',
      '4',
      '55'
    ])
    expect(nodes[1].findAll('td').map((cell) => cell.text())).toEqual([
      'node-b:5801',
      'Timed out',
      '—',
      '—',
      '4 in use (dynamic)',
      '—',
      '—',
      '—'
    ])
    wrapper.unmount()
  })

  test('refreshes without overlap and clears values from unavailable sources', async () => {
    const wrapper = mount(operations, { global: { plugins: [i18n] } })
    await flushPromises()
    let complete!: (snapshot: Overview) => void
    vi.mocked(overviewService.getOverview).mockReturnValueOnce(
      new Promise((resolve) => {
        complete = resolve
      })
    )
    vi.mocked(managerService.getMonitors).mockRejectedValueOnce(new Error('timed out'))
    vi.mocked(managerService.getWorkerResources).mockResolvedValueOnce({
      available: false,
      collectedAt: 2,
      workers: []
    })
    const button = wrapper.findAll('button').find((el) => el.text() === 'Refresh metrics')!
    await button.trigger('click')
    expect(button.element.disabled).toBe(true)
    await button.trigger('click')
    expect(overviewService.getOverview).toHaveBeenCalledTimes(2)
    complete({ ...overview, runningJobs: '9', pendingJobs: '0' })
    await flushPromises()

    const summary = Object.fromEntries(
      wrapper.findAll('dl > div').map((el) => [el.get('dt').text(), el.get('dd').text()])
    )
    expect(summary).toMatchObject({
      'Running jobs': '9',
      'Pending jobs': '0',
      'Active master': '—',
      'Fixed slots used / capacity': '—',
      'Highest reported heap usage': '—'
    })
    expect(wrapper.text()).toContain('Unavailable: Node metrics / Worker resources')
    expect(wrapper.text()).not.toContain('node-a:5801')
    expect(button.element.disabled).toBe(false)
    wrapper.unmount()
  })
})
