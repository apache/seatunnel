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

import { readFileSync } from 'node:fs'
import { fileURLToPath } from 'node:url'
import { describe, expect, test } from 'vitest'

const read = (path: string) => readFileSync(fileURLToPath(new URL(path, import.meta.url)), 'utf8')

const rule = (css: string, selector: string) => {
  const start = css.indexOf(`\n${selector} {`)
  expect(start).toBeGreaterThan(-1)
  return css.slice(start, css.indexOf('\n}', start))
}

describe('job detail DAG sizing', () => {
  // The graph writes its pixel size inline on .dag-container. In flow, that size becomes the
  // content height of a wrapper without a definite height, and the graph resizes to it again.
  test('graph container is out of flow', () => {
    const css = read('../components/directed-acyclic-graph/index.scss')
    expect(rule(css, '.dag-wrapper > .dag-container')).toMatch(/position:\s*absolute;/)
  })

  test('overview height has a fallback for browsers without dvh', () => {
    const css = read('../views/jobs/detail.scss')
    const heights = rule(css, '.job-detail-overview').match(/^\s*height:.*$/gm) || []
    const dvh = heights.findIndex((height) => height.includes('dvh'))
    expect(dvh).toBeGreaterThan(0)
    expect(heights[dvh - 1]).toMatch(/\dvh/)
  })
})
