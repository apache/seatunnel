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

import { reactive } from 'vue'

// Superset-style theme tokens (see Superset THEME_DEFAULT). Unknown keys are ignored.
export interface BrandingToken {
  brandAppName?: string
  brandLogoUrl?: string
  brandLogoAlt?: string
  brandLogoHeight?: string
  brandLogoMargin?: string
  brandLogoHref?: string
  brandFaviconUrl?: string
  colorPrimary?: string
  colorError?: string
  colorWarning?: string
  colorSuccess?: string
  colorInfo?: string
  fontUrls?: string[]
  fontFamily?: string
}

// Optional white-labelling: the engine serves <seatunnel.home>/config/branding/ at /branding/.
// Without a valid branding.json the UI keeps its default look.
export const branding = reactive<{ token: BrandingToken }>({ token: {} })

/** Whether a branding.json with at least one setting is in effect. */
export const isBrandingActive = () => Object.keys(branding.token).length > 0

const COLOR = /^(#[0-9a-f]{3,8}|rgba?\([\d\s.,%/]+\))$/i
const FONT_FAMILY = /^[\w\s,'"-]+$/
const CSS_LENGTH = /^[\w\s.%-]+$/
const SCHEME = /^[a-z][a-z0-9+.-]*:/i
const HTTP_URL = /^https?:\/\/\S+$/i
const IMAGE_DATA_URI = /^data:image\/(png|jpeg|gif|webp|svg\+xml|x-icon|vnd\.microsoft\.icon)[;,]/i

const isText = (v: unknown): v is string => typeof v === 'string' && v.trim() !== ''
// no "..", and no scheme other than http(s), so a file name in config/branding/ or a path
const isPath = (v: string) => !SCHEME.test(v) && !v.split('/').includes('..') && !/\s/.test(v)

/** A file in config/branding/, an absolute path, an http(s) URL or an image data URI. */
const isAssetRef = (v: string) => HTTP_URL.test(v) || IMAGE_DATA_URI.test(v) || isPath(v)
/** A link: a relative or absolute path (stays inside the UI) or an http(s) URL. */
const isLink = (v: string) => HTTP_URL.test(v) || isPath(v)

const STRING_RULES: Record<string, (v: string) => boolean> = {
  brandAppName: () => true,
  brandLogoAlt: () => true,
  brandLogoUrl: isAssetRef,
  brandFaviconUrl: isAssetRef,
  brandLogoHref: isLink,
  brandLogoHeight: (v) => CSS_LENGTH.test(v),
  brandLogoMargin: (v) => CSS_LENGTH.test(v),
  colorPrimary: (v) => COLOR.test(v),
  colorInfo: (v) => COLOR.test(v),
  colorSuccess: (v) => COLOR.test(v),
  colorWarning: (v) => COLOR.test(v),
  colorError: (v) => COLOR.test(v),
  fontFamily: (v) => FONT_FAMILY.test(v)
}

/**
 * Checks the whole file. Either every supported key is valid and the typed token is returned, or
 * nothing is applied and the reasons are listed: a half-valid file must not half-brand the UI.
 */
export function parseBranding(json: unknown): { token?: BrandingToken; errors: string[] } {
  if (typeof json !== 'object' || json === null || Array.isArray(json)) {
    return { errors: ['the file must contain a JSON object'] }
  }
  const raw = (json as { token?: unknown }).token
  if (raw === undefined) return { token: {}, errors: [] }
  if (typeof raw !== 'object' || raw === null || Array.isArray(raw)) {
    return { errors: ['"token" must be an object'] }
  }

  const input = raw as Record<string, unknown>
  const token: Record<string, unknown> = {}
  const errors: string[] = []
  for (const [key, rule] of Object.entries(STRING_RULES)) {
    if (input[key] === undefined) continue
    const value = input[key]
    if (!isText(value)) errors.push(`"${key}" must be a non-empty string`)
    else if (!rule(value.trim())) errors.push(`"${key}" has an unsupported value`)
    else token[key] = value.trim()
  }
  if (input.fontUrls !== undefined) {
    const urls = input.fontUrls
    if (!Array.isArray(urls) || !urls.every((u) => isText(u) && HTTP_URL.test(u.trim()))) {
      errors.push('"fontUrls" must be a list of http(s) URLs')
    } else {
      token.fontUrls = urls.map((u) => (u as string).trim())
    }
  }
  return errors.length ? { errors } : { token: token as BrandingToken, errors }
}

// A bare file name refers to a file in config/branding/; URLs, data URIs and paths are kept.
const resolve = (v?: string) =>
  v && !HTTP_URL.test(v) && !/^(data:|\/)/i.test(v) ? `branding/${v}` : v

export async function loadBranding() {
  let json: unknown
  try {
    const res = await fetch('branding/branding.json', { cache: 'no-cache' })
    if (!res.ok) return // no branding configured
    json = await res.json()
  } catch {
    return // not reachable or not JSON: keep the default look
  }

  const { token, errors } = parseBranding(json)
  if (!token) {
    console.warn(`Ignoring branding.json: ${errors.join('; ')}`)
    return
  }

  token.brandLogoUrl = resolve(token.brandLogoUrl)
  token.brandFaviconUrl = resolve(token.brandFaviconUrl)
  branding.token = token
  if (token.brandAppName) document.title = token.brandAppName
  if (token.brandFaviconUrl) {
    document.querySelector('link[rel="icon"]')?.setAttribute('href', token.brandFaviconUrl)
  }
  token.fontUrls?.forEach((href) => {
    const link = document.createElement('link')
    link.rel = 'stylesheet'
    link.href = href
    document.head.appendChild(link)
  })
  if (token.fontFamily) document.body.style.fontFamily = token.fontFamily
}
