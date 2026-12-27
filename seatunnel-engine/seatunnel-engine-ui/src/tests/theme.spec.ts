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

import { setActivePinia, createPinia } from 'pinia'
import { afterEach, beforeEach, describe, expect, it, vi } from 'vitest'
import { useSettingStore } from '../store/setting/index'

describe('Setting Store theme', () => {
  beforeEach(() => {
    // plain in-memory storage, independent of the test runner's Node version
    const data = new Map<string, string>()
    vi.stubGlobal('localStorage', {
      getItem: (key: string) => data.get(key) ?? null,
      setItem: (key: string, value: string) => void data.set(key, value),
      removeItem: (key: string) => void data.delete(key),
      clear: () => data.clear()
    })
    setActivePinia(createPinia())
  })

  afterEach(() => {
    vi.unstubAllGlobals()
  })

  it('defaults to the light theme', () => {
    expect(useSettingStore().theme).toBe('light')
  })

  it('toggles between light and dark and remembers the choice', () => {
    const setting = useSettingStore()
    setting.toggleTheme()
    expect(setting.theme).toBe('dark')
    expect(localStorage.getItem('seatunnel.ui.theme')).toBe('dark')

    setting.toggleTheme()
    expect(setting.theme).toBe('light')
    expect(localStorage.getItem('seatunnel.ui.theme')).toBe('light')
  })

  it('starts in the stored theme and ignores unknown values', () => {
    localStorage.setItem('seatunnel.ui.theme', 'dark')
    setActivePinia(createPinia())
    expect(useSettingStore().theme).toBe('dark')

    localStorage.setItem('seatunnel.ui.theme', 'neon')
    setActivePinia(createPinia())
    expect(useSettingStore().theme).toBe('light')
  })
})
