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

import { describe, expect, it } from 'vitest'
import { resolveApiBase } from '@/service/api-base'

describe('resolveApiBase', () => {
  it('uses the configured base when one is set', () => {
    expect(resolveApiBase('/api', '/console/')).toBe('/api')
  })

  it('serves the API from the root when the UI is at the root', () => {
    expect(resolveApiBase('', '/')).toBe('')
    expect(resolveApiBase(undefined, '/index.html')).toBe('')
  })

  it('keeps the context-path the UI is served under', () => {
    expect(resolveApiBase('', '/console/')).toBe('/console')
    expect(resolveApiBase('', '/console/index.html')).toBe('/console')
    expect(resolveApiBase(undefined, '/a/b/')).toBe('/a/b')
  })
})
