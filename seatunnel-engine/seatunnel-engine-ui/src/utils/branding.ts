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
// Without a branding.json the UI keeps its default look.
export const branding = reactive<{ token: BrandingToken }>({ token: {} })

// A URL / data URI is used as is; a bare file name refers to a file in config/branding/.
const resolve = (v?: string) => (v && !/^(https?:|data:|\/)/i.test(v) ? `branding/${v}` : v)

export async function loadBranding() {
  try {
    const res = await fetch('branding/branding.json', { cache: 'no-cache' })
    if (!res.ok) return
    const t: BrandingToken = { ...(await res.json()).token }
    t.brandLogoUrl = resolve(t.brandLogoUrl)
    t.brandFaviconUrl = resolve(t.brandFaviconUrl)
    branding.token = t
    if (t.brandAppName) document.title = t.brandAppName
    if (t.brandFaviconUrl) {
      document.querySelector('link[rel="icon"]')?.setAttribute('href', t.brandFaviconUrl)
    }
    t.fontUrls?.forEach((href) => {
      const link = document.createElement('link')
      link.rel = 'stylesheet'
      link.href = href
      document.head.appendChild(link)
    })
    if (t.fontFamily) document.body.style.fontFamily = t.fontFamily
  } catch {
    // no branding configured
  }
}
