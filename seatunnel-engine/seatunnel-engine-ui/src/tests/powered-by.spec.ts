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

import { mount } from '@vue/test-utils'
import { afterEach, describe, expect, it } from 'vitest'
import PoweredBy, { SEATUNNEL_SITE } from '../layouts/main/footer'
import { branding, isBrandingActive } from '../utils/branding'

describe('Powered by Apache SeaTunnel footer', () => {
  afterEach(() => {
    branding.token = {}
  })

  it('is active only when branding.json sets something', () => {
    branding.token = {}
    expect(isBrandingActive()).toBe(false)
    branding.token = { colorPrimary: '#7737ab' }
    expect(isBrandingActive()).toBe(true)
  })

  it('links to the official project site in a new tab', () => {
    branding.token = { brandAppName: 'Acme Data Platform' }
    const link = mount(PoweredBy).find('a')
    expect(link.text()).toBe('Powered by Apache SeaTunnel')
    expect(link.attributes('href')).toBe(SEATUNNEL_SITE)
    expect(link.attributes('target')).toBe('_blank')
    expect(link.attributes('rel')).toBe('noopener noreferrer')
  })
})
