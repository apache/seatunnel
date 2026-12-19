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

describe('Job overview graph sizing', () => {
  it('keeps the graph inside the viewport-sized panel when dvh is unsupported', () => {
    // Let the browser discard declarations with an unknown unit before it applies the cascade.
    cy.intercept('GET', '**/*.css', (request) => {
      request.continue((response) => {
        response.body = response.body.replace(/(\d)dvh\b/g, '$1unsupportedunit')
      })
    })
    cy.intercept('GET', '**/job-info/1', {
      jobId: '1',
      jobName: 'Graph sizing',
      jobStatus: 'FINISHED',
      envOptions: {},
      metrics: {},
      jobDag: {
        jobId: '1',
        pipelineEdges: { 1: [{ inputVertexId: '1', targetVertexId: '2' }] },
        vertexInfoMap: [
          { vertexId: 1, type: 'source', vertexName: 'Source', tablePaths: [] },
          { vertexId: 2, type: 'sink', vertexName: 'Sink', tablePaths: [] }
        ]
      }
    })
    cy.viewport(1440, 900)
    cy.visit('/#/jobs/1')
    cy.get('.dag-container .x6-node').should('have.length', 2)

    for (const height of [900, 1200, 900]) {
      cy.viewport(1440, height)
      cy.get('.job-detail-overview').should(($overview) => {
        const panel = $overview[0]
        const wrapper = panel.querySelector('.dag-wrapper') as HTMLElement
        const canvas = wrapper.querySelector('.dag-container') as HTMLElement
        const bounds = wrapper.getBoundingClientRect()
        const graph = canvas.getBoundingClientRect()
        expect(panel.offsetHeight).to.equal(Math.max(576, 0.9 * height - 225))
        expect(graph.top).to.be.closeTo(bounds.top + wrapper.clientTop, 1)
        expect(graph.left).to.be.closeTo(bounds.left + wrapper.clientLeft, 1)
        expect(graph.width).to.be.closeTo(wrapper.clientWidth, 2)
        expect(graph.height).to.be.closeTo(wrapper.clientHeight, 2)
      })
    }
  })
})
