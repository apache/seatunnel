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

import { defineComponent, h, onUnmounted, ref } from 'vue'
import { NAlert, NButton, NDataTable, NTag } from 'naive-ui'
import { useI18n } from 'vue-i18n'
import { JobsService } from '@/service/job'
import type { DataTableColumns } from 'naive-ui'
import type { Job } from '@/service/job/types'
import { useRouter } from 'vue-router'
import { getColorFromStatus } from '@/utils/getTypeFromStatus'

export default defineComponent({
  setup() {
    const { t } = useI18n()

    const jobs = ref([] as Job[])
    const page = ref(1)
    const pageSize = ref(10)
    const total = ref(0)
    const refreshFailed = ref(false)

    let timer: ReturnType<typeof setTimeout> | undefined
    let fetchVersion = 0
    let disposed = false
    const fetch = async () => {
      if (disposed) {
        return
      }
      if (timer) {
        clearTimeout(timer)
        timer = undefined
      }
      const currentVersion = ++fetchVersion
      const isCurrent = () => !disposed && currentVersion === fetchVersion
      try {
        const res = await JobsService.getFinishedJobs(page.value, pageSize.value)
        if (!isCurrent()) {
          return
        }
        jobs.value = res.data || []
        total.value = res.total || 0
        refreshFailed.value = false
      } catch {
        if (isCurrent()) {
          refreshFailed.value = true
        }
      } finally {
        if (isCurrent()) {
          timer = setTimeout(fetch, 5000)
        }
      }
    }
    onUnmounted(() => {
      disposed = true
      fetchVersion++
      if (timer) {
        clearTimeout(timer)
        timer = undefined
      }
    })

    fetch()

    const router = useRouter()
    function createColumns(): DataTableColumns<Job> {
      const view = (job: Job) => {
        router.push({ name: 'detail', params: { jobId: job.jobId } })
      }
      return [
        {
          title: 'No',
          key: 'No',
          render: (row, index) => h('div', index + 1)
        },
        {
          title: 'Id',
          key: 'jobId',
          sorter: 'default'
        },
        {
          title: 'Name',
          key: 'jobName',
          sorter: 'default'
        },
        {
          title: 'Create Time',
          key: 'createTime',
          sorter: 'default'
        },
        {
          title: 'Finish Time',
          key: 'finishTime',
          sorter: 'default'
        },
        {
          title: 'Status',
          key: 'jobStatus',
          render(row) {
            return (
                <NTag bordered={false} color={getColorFromStatus(row.jobStatus)}>
                  {row.jobStatus}
                </NTag>
            )
          }
        },
        {
          title: 'Action',
          key: 'actions',
          render(row) {
            return h(
                NButton,
                {
                  strong: true,
                  tertiary: true,
                  size: 'small',
                  onClick: () => view(row)
                },
                { default: () => 'View' }
            )
          }
        }
      ]
    }

    const columns = createColumns()
    return () => (
        <div class="w-full bg-white p-6 border border-gray-100 rounded-xl">
          <h2 class="font-bold text-2xl pb-6">{t('jobs.finishedJobs')}</h2>
          {refreshFailed.value && (
            <NAlert class="mb-4" type="warning">
              {t('jobs.finishedJobsRefreshFailed')}
            </NAlert>
          )}
          <NDataTable columns={columns} data={jobs.value} remote={true} pagination={{
            page: page.value,
            pageSize: pageSize.value,
            itemCount: total.value,
            showSizePicker: true,
            pageSizes: [10, 20, 50, 100, 500],
            showQuickJumper: true,
            onUpdatePage: (newPage: number) => {
              page.value = newPage
              fetch()
            },
            onUpdatePageSize: (newPageSize: number) => {
              pageSize.value = newPageSize
              page.value = 1
              fetch()
            }
          }} bordered={false} />
        </div>
    )
  }
})
