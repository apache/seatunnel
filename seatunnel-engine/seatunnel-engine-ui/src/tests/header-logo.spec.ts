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
import { afterEach, beforeEach, describe, expect, it } from 'vitest'
import Logo from '../layouts/main/header/logo'
import { branding } from '../utils/branding'

describe('Header logo', () => {
  beforeEach(() => {
    branding.token = {}
    // the engine can be served below a context path such as /console
    window.history.pushState({}, '', '/console/')
  })

  afterEach(() => {
    window.history.pushState({}, '', '/')
  })

  it('shows the default name and no link without branding', () => {
    const wrapper = mount(Logo)
    expect(wrapper.text()).toContain('Apache SeaTunnel')
    expect(wrapper.find('a').exists()).toBe(false)
  })

  it('shows the branded name, logo and alternative text', () => {
    branding.token = {
      brandAppName: 'Acme Data Platform',
      brandLogoUrl: 'branding/acme.svg',
      brandLogoAlt: 'Acme',
      brandLogoHeight: '36px'
    }
    const wrapper = mount(Logo)
    expect(wrapper.text()).toContain('Acme Data Platform')
    const img = wrapper.find('img')
    expect(img.attributes('src')).toBe('branding/acme.svg')
    expect(img.attributes('alt')).toBe('Acme')
    expect((img.element as HTMLImageElement).style.height).toBe('36px')
  })

  it('keeps a relative home link inside the context path', () => {
    branding.token = { brandLogoUrl: 'branding/acme.svg', brandLogoHref: './' }
    const link = mount(Logo).find('a').element as HTMLAnchorElement
    expect(new URL(link.href).pathname).toBe('/console/')
  })

  it('leaves an explicit external link alone', () => {
    branding.token = {
      brandLogoUrl: 'branding/acme.svg',
      brandLogoHref: 'https://acme.example.com/'
    }
    const link = mount(Logo).find('a').element as HTMLAnchorElement
    expect(link.href).toBe('https://acme.example.com/')
  })
  it('bounds a custom logo that has no explicit height', () => {
    // a wide, high-resolution image would otherwise load at its natural size
    branding.token = { brandLogoUrl: 'branding/wide-logo.png' }
    const img = mount(Logo).find('img').element as HTMLImageElement
    expect(img.style.height).toBe('')
    expect(img.style.maxHeight).toBe('3rem')
    expect(img.style.maxWidth).toBe('12rem')
  })

  it('keeps an explicit logo height inside the same bound', () => {
    branding.token = { brandLogoUrl: 'branding/wide-logo.png', brandLogoHeight: '36px' }
    const img = mount(Logo).find('img').element as HTMLImageElement
    expect(img.style.height).toBe('36px')
    expect(img.style.maxHeight).toBe('3rem')
  })

  it('leaves the built-in logo to its fixed size classes', () => {
    const img = mount(Logo).find('img')
    expect(img.classes()).toContain('h-12')
    expect((img.element as HTMLImageElement).style.maxHeight).toBe('')
  })
})
