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

import { defineComponent } from 'vue'
import { NSpace } from 'naive-ui'
import logo from '@/assets/logo.png'
import { branding } from '@/utils/branding'

// A custom logo never grows past the header, even without brandLogoHeight: 3rem is the size of
// the built-in logo (h-12) and the header is 4rem high.
const LOGO_MAX_HEIGHT = '3rem'
const LOGO_MAX_WIDTH = '12rem'

const Logo = defineComponent({
  setup() {
    return () => {
      const t = branding.token
      const img = (
        <img
          src={t.brandLogoUrl || logo}
          alt={t.brandLogoAlt || 'logo'}
          class={t.brandLogoUrl ? 'object-contain' : 'h-12 w-12'}
          style={{
            height: t.brandLogoHeight,
            margin: t.brandLogoMargin,
            ...(t.brandLogoUrl ? { maxHeight: LOGO_MAX_HEIGHT, maxWidth: LOGO_MAX_WIDTH } : {})
          }}
        />
      )
      return (
        <NSpace justify="start" align="center" class="h-16 pl-6">
          {t.brandLogoHref ? <a href={t.brandLogoHref}>{img}</a> : img}
          <h2 class="text-2xl font-bold">{t.brandAppName || 'Apache SeaTunnel'}</h2>
        </NSpace>
      )
    }
  }
})

export default Logo
