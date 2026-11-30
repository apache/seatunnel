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

const Logo = defineComponent({
  setup() {
    return () => {
      const t = branding.token
      const img = (
        <img
          src={t.brandLogoUrl || logo}
          alt={t.brandLogoAlt || 'logo'}
          class={t.brandLogoUrl ? 'ml-6 object-contain' : 'h-12 w-12 ml-6'}
          style={{ height: t.brandLogoHeight, margin: t.brandLogoMargin }}
        />
      )
      return (
        <NSpace justify="start" align="center" class="h-16">
          {t.brandLogoHref ? <a href={t.brandLogoHref}>{img}</a> : img}
          <h2 class="text-2xl font-bold">{t.brandAppName || 'Apache SeaTunnel'}</h2>
        </NSpace>
      )
    }
  }
})

export default Logo
