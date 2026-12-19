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

import { afterEach, beforeEach, describe, expect, it, vi } from 'vitest'
import { branding, loadBranding } from '../utils/branding'

const respond = (body: unknown, ok = true) =>
  vi.stubGlobal('fetch', vi.fn().mockResolvedValue({ ok, json: async () => body }))

describe('branding', () => {
  beforeEach(() => {
    branding.token = {}
    document.head.innerHTML =
      '<title>Seatunnel Engine UI</title><link rel="icon" href="/favicon.ico">'
    document.body.style.fontFamily = ''
  })

  afterEach(() => {
    vi.unstubAllGlobals()
  })

  it('keeps the default look when there is no branding file', async () => {
    respond({}, false)
    await loadBranding()
    expect(branding.token).toEqual({})
    expect(document.title).toBe('Seatunnel Engine UI')
    expect(document.querySelector('link[rel="icon"]')?.getAttribute('href')).toBe('/favicon.ico')
  })

  it('keeps the default look when the request fails or the file is not a token object', async () => {
    vi.stubGlobal('fetch', vi.fn().mockRejectedValue(new Error('offline')))
    await loadBranding()
    expect(branding.token).toEqual({})

    respond({})
    await loadBranding()
    expect(branding.token).toEqual({})
    expect(document.title).toBe('Seatunnel Engine UI')
  })

  it('applies the app name, title and favicon', async () => {
    respond({
      token: {
        brandAppName: 'Acme Data Platform',
        brandFaviconUrl: 'acme.svg',
        colorPrimary: '#2f6fed'
      }
    })
    await loadBranding()
    expect(branding.token.brandAppName).toBe('Acme Data Platform')
    expect(branding.token.colorPrimary).toBe('#2f6fed')
    expect(document.title).toBe('Acme Data Platform')
    expect(document.querySelector('link[rel="icon"]')?.getAttribute('href')).toBe(
      'branding/acme.svg'
    )
  })

  it('turns bare file names into branding/ paths and leaves URLs alone', async () => {
    respond({
      token: { brandLogoUrl: 'logo.svg', brandFaviconUrl: 'https://cdn.example.com/f.ico' }
    })
    await loadBranding()
    expect(branding.token.brandLogoUrl).toBe('branding/logo.svg')
    expect(branding.token.brandFaviconUrl).toBe('https://cdn.example.com/f.ico')

    respond({ token: { brandLogoUrl: 'data:image/svg+xml;base64,AAAA' } })
    await loadBranding()
    expect(branding.token.brandLogoUrl).toBe('data:image/svg+xml;base64,AAAA')

    respond({ token: { brandLogoUrl: '/static/logo.png' } })
    await loadBranding()
    expect(branding.token.brandLogoUrl).toBe('/static/logo.png')
  })

  it('adds font stylesheets and the font family', async () => {
    respond({
      token: {
        fontUrls: ['https://fonts.example.com/a.css', 'https://fonts.example.com/b.css'],
        fontFamily: 'Manrope, sans-serif'
      }
    })
    await loadBranding()
    const sheets = [...document.querySelectorAll('link[rel="stylesheet"]')].map((l) =>
      l.getAttribute('href')
    )
    expect(sheets).toEqual(['https://fonts.example.com/a.css', 'https://fonts.example.com/b.css'])
    expect(document.body.style.fontFamily).toContain('Manrope')
  })
  describe('validation', () => {
    const rejected = async (token: unknown) => {
      const warn = vi.spyOn(console, 'warn').mockImplementation(() => {})
      respond({ token: { brandAppName: 'Should not apply', ...(token as object) } })
      await loadBranding()
      expect(branding.token).toEqual({}) // all or nothing
      expect(document.title).toBe('Seatunnel Engine UI')
      expect(warn).toHaveBeenCalledOnce()
      warn.mockRestore()
    }

    it('applies nothing when fontUrls is malformed', async () => {
      await rejected({ fontUrls: 'https://fonts.example.com/a.css' })
      await rejected({ fontUrls: [42] })
      await rejected({ fontUrls: ['javascript:alert(1)'] })
      await rejected({ fontUrls: ['/local/font.css'] })
      expect(document.querySelectorAll('link[rel="stylesheet"]').length).toBe(0)
    })

    it('applies nothing when a field has the wrong type', async () => {
      await rejected({ brandLogoAlt: 5 })
      await rejected({ colorPrimary: ['#fff'] })
      await rejected({ brandLogoUrl: { src: 'x' } })
      await rejected({ brandLogoHeight: '' })
    })

    it('applies nothing for unsafe or unsupported values', async () => {
      await rejected({ colorPrimary: 'blue; background:red' })
      await rejected({ colorPrimary: 'not-a-colour' })
      await rejected({ brandLogoHref: 'javascript:alert(1)' })
      await rejected({ brandLogoUrl: 'data:text/html;base64,AAAA' })
      await rejected({ brandLogoUrl: '../secret.png' })
      await rejected({ brandFaviconUrl: 'file:///etc/passwd' })
      await rejected({ fontFamily: 'Manrope; } body { display:none' })
    })

    it('applies nothing when the file or the token has the wrong shape', async () => {
      const warn = vi.spyOn(console, 'warn').mockImplementation(() => {})
      for (const body of [[], 'text', null, { token: 'x' }, { token: [] }]) {
        respond(body)
        await loadBranding()
        expect(branding.token).toEqual({})
      }
      expect(warn).toHaveBeenCalledTimes(5)
      warn.mockRestore()
    })

    it('accepts colours, paths, links and ignores unknown keys', async () => {
      respond({
        token: {
          colorPrimary: '#2f6fed',
          colorError: 'rgb(224, 67, 85)',
          colorWarning: 'rgba(252, 199, 0, 0.9)',
          brandLogoUrl: 'sub/logo.png',
          brandLogoHref: './',
          brandLogoHeight: '36px',
          brandLogoMargin: '14px 0',
          colorLink: '#7737ab',
          somethingElse: { nested: true }
        }
      })
      await loadBranding()
      expect(branding.token.colorPrimary).toBe('#2f6fed')
      expect(branding.token.brandLogoUrl).toBe('branding/sub/logo.png')
      expect(branding.token.brandLogoHref).toBe('./')
      expect(branding.token).not.toHaveProperty('colorLink')
      expect(branding.token).not.toHaveProperty('somethingElse')
    })
  })
})
