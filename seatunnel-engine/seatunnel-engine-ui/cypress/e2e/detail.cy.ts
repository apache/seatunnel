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

// An unbroken table path is the value that used to squeeze the label column of
// the vertex drawer down to one character per line.
const longTablePath = `public.${'x'.repeat(160)}`

const metricsFor = (path: string) => ({
  SourceReceivedBytes: '119028',
  SourceReceivedBytesPerSeconds: '1024',
  SourceReceivedCount: '141',
  SourceReceivedQPS: '10',
  SinkWriteBytes: '98304',
  SinkWriteBytesPerSeconds: '512',
  SinkWriteCount: '138',
  SinkWriteQPS: '9',
  TableSourceReceivedBytes: { [path]: '119028' },
  TableSourceReceivedCount: { [path]: '141' },
  TableSourceReceivedQPS: { [path]: '10' },
  TableSourceReceivedBytesPerSeconds: { [path]: '1024' },
  TableSinkWriteBytes: { [path]: '98304' },
  TableSinkWriteCount: { [path]: '138' },
  TableSinkWriteQPS: { [path]: '9' },
  TableSinkWriteBytesPerSeconds: { [path]: '512' },
  FlushSignalTotalPerVertex: { '1.1': '10', '3.1': '10' },
  FlushSignalQueueSuccessTotalPerVertex: { '1.1': '10' },
  FlushSignalQueueFailureTotalPerVertex: {},
  FlushSignalSinkSuccessTotalPerVertex: { '3.1': '10' },
  FlushSignalSinkFailureTotalPerVertex: {}
})

const job = {
  jobId: '1057854899477282817',
  jobName: 'Drawer-Layout-Job',
  jobStatus: 'RUNNING',
  errorMsg: '',
  createTime: '2026-12-10 10:00:00',
  finishTime: '',
  envOptions: { 'job.mode': 'STREAMING', parallelism: '2', 'checkpoint.interval': '10000' },
  jobDag: {
    jobId: '1057854899477282817',
    pipelineEdges: {
      '1': [
        { inputVertexId: '1', targetVertexId: '2' },
        { inputVertexId: '2', targetVertexId: '3' }
      ]
    },
    vertexInfoMap: [
      {
        vertexId: 1,
        type: 'source',
        vertexName: 'pipeline-1 [Source[0]-JdbcSource]',
        tablePaths: [longTablePath]
      },
      {
        vertexId: 2,
        type: 'transform',
        vertexName: 'pipeline-1 [Transform[0]-Sql]',
        tablePaths: [longTablePath]
      },
      {
        vertexId: 3,
        type: 'sink',
        vertexName: 'pipeline-1 [Sink[0]-JdbcSink]',
        tablePaths: [longTablePath]
      }
    ]
  },
  // Keep metric names short: the long table path alone is what used to squeeze
  // the label column.
  metrics: metricsFor('public.users'),
  pluginJarsUrls: []
}

const emptyRealtime = { bucketMs: 5000, fromMs: 0, toMs: 0, edges: [], vertices: [] }

const assertReadableDrawer = () => {
  cy.get('.job-detail-drawer').should('be.visible')

  cy.get('.job-detail-drawer .n-descriptions-table').should(($table) => {
    const headers = Array.from($table[0].querySelectorAll('th')) as HTMLElement[]

    expect(headers.length).to.be.greaterThan(3)
    for (const header of headers) {
      expect(
        header.getBoundingClientRect().width,
        `label "${header.textContent}" keeps a readable width`
      ).to.be.at.least(120)
    }

    // The short keys are a proxy for "one character per line": before the fix
    // they wrapped into stacked single characters as soon as a value was long.
    for (const header of headers.slice(0, 3)) {
      const range = header.ownerDocument.createRange()
      range.selectNodeContents(header)
      const lines = Array.from(range.getClientRects()).filter((rect) => rect.width > 0)
      expect(
        lines.length,
        `label "${header.textContent}" does not wrap one character per line`
      ).to.be.at.most(2)
    }
  })

  cy.get('.tab-wrap').then(($wrap) => {
    const tabWidth = $wrap[0].getBoundingClientRect().width
    cy.get('.job-detail-drawer').should(($drawer) => {
      // On desktop the drawer must stay wide enough for a two-column table; on
      // narrow screens it falls back to almost the full tab area.
      expect($drawer[0].getBoundingClientRect().width).to.be.at.least(Math.min(520, tabWidth * 0.9))
    })
  })
}

describe('Job detail vertex drawer', () => {
  beforeEach(() => {
    cy.intercept('GET', '**/overview', {
      projectVersion: 'test',
      gitCommitAbbrev: 'test',
      totalSlot: '4',
      unassignedSlot: '1',
      workers: '2',
      runningJobs: '1'
    })
    cy.intercept('GET', '**/job-info/**', job).as('jobInfo')
    cy.intercept('GET', '**/metrics/realtime/jobs/**/edges*', emptyRealtime)
    cy.intercept('GET', '**/metrics/realtime/jobs/**/vertices*', emptyRealtime)
  })

  it('shows shared-table metrics only in the drawer of the reporting sink', () => {
    const sinks = [0, 1].map((index) => ({
      vertexId: index + 2,
      type: 'sink',
      vertexName: `pipeline-1 [Sink[${index}]-FakeSink]`,
      tablePaths: ['fake']
    }))
    cy.intercept('GET', '**/job-info/**', {
      ...job,
      jobDag: {
        ...job.jobDag,
        vertexInfoMap: [job.jobDag.vertexInfoMap[0], ...sinks],
        pipelineEdges: {
          '1': [
            { inputVertexId: '1', targetVertexId: '2' },
            { inputVertexId: '1', targetVertexId: '3' }
          ]
        }
      },
      metrics: {
        TableSinkWriteCount: { 'Sink[0].fake': '37' },
        TableSinkWriteBytes: { 'Sink[0].fake': '2048' }
      }
    }).as('sharedTableJob')
    cy.viewport(1440, 900)
    cy.visit(`/#/jobs/${job.jobId}`)
    cy.wait('@sharedTableJob')

    cy.contains('.job-detail-table td', sinks[0].vertexName).click()
    cy.get('.job-detail-drawer').within(() => {
      cy.get('.n-drawer-header').should('contain', sinks[0].vertexName)
      cy.contains('tr', 'TableSinkWriteCount.fake').find('td').should('have.text', '37')
      cy.contains('tr', 'TableSinkWriteBytes.fake').find('td').should('have.text', '2048')
      cy.get('.n-drawer-header__close').click()
    })
    cy.get('.job-detail-drawer').should('not.exist')

    cy.contains('.job-detail-table td', sinks[1].vertexName).click()
    cy.get('.job-detail-drawer').within(() => {
      cy.get('.n-drawer-header').should('contain', sinks[1].vertexName)
      cy.get('.n-descriptions-table')
        .should('not.contain', 'TableSinkWriteCount.fake')
        .and('not.contain', 'TableSinkWriteBytes.fake')
    })
  })

  for (const { width, vertex } of [
    { width: 1920, vertex: 'JdbcSource' },
    { width: 1440, vertex: 'JdbcSink' },
    { width: 768, vertex: 'JdbcSource' }
  ]) {
    it(`keeps labels readable when a long value is shown at ${width}px`, () => {
      cy.viewport(width, 900)
      cy.visit('/#/jobs/1057854899477282817')
      cy.wait('@jobInfo')

      cy.contains('.node', vertex).click()

      assertReadableDrawer()
    })
  }
})
