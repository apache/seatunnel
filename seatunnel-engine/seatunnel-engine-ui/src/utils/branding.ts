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

export interface Branding {
  appName?: string
  logo?: string
  favicon?: string
  primaryColor?: string
}

// Optional white-labelling: the engine serves <seatunnel.home>/config/branding/ at /branding/.
// Without a branding.json the UI keeps its default look.
export const branding = reactive<Branding>({})

// "logo" may be a full URL / data URI, or a file name inside config/branding/.
const resolve = (v?: string) => (v && !/^(https?:|data:|\/)/i.test(v) ? `branding/${v}` : v)

export async function loadBranding() {
  try {
    const res = await fetch('branding/branding.json', { cache: 'no-cache' })
    if (!res.ok) return
    const json: Branding = await res.json()
    Object.assign(branding, json, {
      logo: resolve(json.logo),
      favicon: resolve(json.favicon)
    })
    if (branding.appName) document.title = branding.appName
    if (branding.favicon) {
      document
        .querySelector<HTMLLinkElement>('link[rel="icon"]')
        ?.setAttribute('href', branding.favicon)
    }
  } catch {
    // no branding configured
  }
}
