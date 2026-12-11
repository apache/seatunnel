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
import { createPinia, setActivePinia } from 'pinia'
import { afterEach, beforeEach, describe, expect, it, vi } from 'vitest'
import { nextTick } from 'vue'
import App from '../App'
import i18n from '../locales'
import Info from '../layouts/main/header/info'
import { useSettingStore } from '../store/setting'

vi.mock('@/service/overview', () => ({
  overviewService: {
    getOverview: vi.fn().mockResolvedValue({ projectVersion: '1.0', gitCommitAbbrev: 'abc' })
  }
}))

const mountInfo = () => mount(Info, { global: { plugins: [createPinia(), i18n] } })

describe('Theme toggle in the header', () => {
  beforeEach(() => {
    // plain in-memory storage, independent of the test runner's Node version
    const data = new Map<string, string>()
    vi.stubGlobal('localStorage', {
      getItem: (key: string) => data.get(key) ?? null,
      setItem: (key: string, value: string) => void data.set(key, value),
      removeItem: (key: string) => void data.delete(key),
      clear: () => data.clear()
    })
    i18n.global.locale.value = 'en_US'
    setActivePinia(createPinia())
  })

  afterEach(() => {
    vi.unstubAllGlobals()
  })

  const toggle = (wrapper: ReturnType<typeof mountInfo>) =>
    wrapper.findAll('button').find((b) => b.attributes('aria-pressed') !== undefined)!

  it('is a real, focusable button with a localized name and a pressed state', () => {
    const button = toggle(mountInfo())
    expect(button.element.tagName).toBe('BUTTON')
    expect(button.attributes('disabled')).toBeUndefined()
    expect(button.attributes('tabindex')).not.toBe('-1')
    expect(button.attributes('aria-label')).toBe('Dark mode')
    expect(button.attributes('aria-pressed')).toBe('false')
  })

  it('switches to the pressed state and back when clicked', async () => {
    const wrapper = mountInfo()
    const button = toggle(wrapper)

    await button.trigger('click')
    expect(button.attributes('aria-pressed')).toBe('true')
    expect(button.attributes('aria-label')).toBe('Dark mode') // the name stays constant

    await button.trigger('click')
    expect(button.attributes('aria-pressed')).toBe('false')
  })

  it('shows the pressed state for a remembered dark choice', () => {
    localStorage.setItem('seatunnel.ui.theme', 'dark')
    expect(toggle(mountInfo()).attributes('aria-pressed')).toBe('true')
  })

  it('has a Chinese accessible name', async () => {
    i18n.global.locale.value = 'zh_CN'
    const wrapper = mountInfo()
    await nextTick()
    expect(toggle(wrapper).attributes('aria-label')).toBe('深色模式')
  })

  it('applies the theme to the page when the store changes', async () => {
    const pinia = createPinia()
    setActivePinia(pinia)
    mount(App, { global: { plugins: [pinia, i18n], stubs: { 'router-view': true } } })
    expect(document.documentElement.dataset.theme).toBe('light')

    useSettingStore().toggleTheme()
    await nextTick()
    expect(document.documentElement.dataset.theme).toBe('dark')

    useSettingStore().toggleTheme()
    await nextTick()
    expect(document.documentElement.dataset.theme).toBe('light')
  })
})
