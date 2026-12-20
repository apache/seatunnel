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

export const SEATUNNEL_SITE = 'https://seatunnel.apache.org/'

// Shown whenever custom branding is active, so users can still identify the underlying project.
// Deliberately not configurable.
const PoweredBy = defineComponent({
  setup() {
    return () => (
      <div class="h-7 flex items-center justify-center text-xs opacity-60">
        <a href={SEATUNNEL_SITE} target="_blank" rel="noopener noreferrer">
          Powered by Apache SeaTunnel
        </a>
      </div>
    )
  }
})

export default PoweredBy
