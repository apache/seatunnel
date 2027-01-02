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

describe('Job detail', () => {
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
    cy.intercept('GET', '**/metrics/realtime/jobs/**/edges*', emptyRealtime).as('edges')
    cy.intercept('GET', '**/metrics/realtime/jobs/**/vertices*', emptyRealtime).as('vertices')
  })

  it('stops polling realtime metrics when a running job disappears', () => {
    cy.clock(0, ['setTimeout', 'clearTimeout', 'setInterval', 'clearInterval'])
    cy.visit(`/#/jobs/${job.jobId}`)
    cy.wait(['@jobInfo', '@edges', '@vertices'])

    cy.intercept('GET', '**/job-info/**', { jobId: job.jobId, found: false }).as('missingJob')
    cy.tick(5000)
    cy.wait('@missingJob')
    cy.contains('Job not found').should('be.visible')

    // Observe new requests in the browser so earlier polls can finish in flight.
    cy.window().then((win) => {
      cy.spy(win.XMLHttpRequest.prototype, 'open')
        .withArgs('GET', Cypress.sinon.match(/\/metrics\/realtime\/jobs\/\d+\/(edges|vertices)/))
        .as('metricsAfterMissing')
    })
    cy.tick(6000)
    // Let timer-triggered Axios promises drain before checking request starts.
    cy.then(() => Cypress.Promise.delay(0))
    cy.get('@metricsAfterMissing').should('not.have.been.called')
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
