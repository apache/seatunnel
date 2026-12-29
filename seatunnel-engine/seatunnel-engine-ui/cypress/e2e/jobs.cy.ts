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

describe('Finished Jobs', () => {
  it('marks stale results until the selected page loads on retry', () => {
    cy.clock()
    cy.intercept('GET', '**/overview', { projectVersion: 'test' })
    cy.intercept('GET', '**/running-jobs/summary*', { data: [], total: 0 })
    let failSecondPage = true
    cy.intercept({ method: 'GET', pathname: '**/finished-jobs' }, (req) => {
      const page = req.query.page
      if (page === '2' && failSecondPage) {
        failSecondPage = false
        req.reply({ statusCode: 503 })
        return
      }
      req.reply({
        data: [{ jobId: page, jobName: `Job on page ${page}`, jobStatus: 'FINISHED' }],
        total: 11
      })
    })

    cy.visit('/#/jobs')
    cy.contains('Job on page 1').should('be.visible')
    cy.contains('.n-pagination-item', '2').click()
    cy.contains('Failed to load this page').should('be.visible')
    cy.contains('Job on page 1').should('be.visible')

    cy.tick(5000)
    cy.contains('Job on page 2').should('be.visible')
    cy.contains('Failed to load this page').should('not.exist')
  })
})
