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

import axios from 'axios'
import type {
  AxiosRequestConfig,
  AxiosResponse,
  AxiosError,
  InternalAxiosRequestConfig
} from 'axios'
import log from '@/utils/log'
import { resolveApiBase } from './api-base'

const handleError = (res: AxiosResponse<any, any>) => {
  if (import.meta.env.MODE === 'development') {
    log.capsule('SeaTunnel', 'UI')
    log.error(res)
  }
}

const baseRequestConfig: AxiosRequestConfig = {
  timeout: 6000,
  baseURL: resolveApiBase(import.meta.env.VITE_APP_API_BASE, window.location.pathname)
}

const service = axios.create(baseRequestConfig)

const err = (err: AxiosError): Promise<AxiosError> => {
  // if (err.response?.status === 401) {
  // }
  return Promise.reject(err)
}

service.interceptors.request.use((config: InternalAxiosRequestConfig) => {
  return config
}, err)

service.interceptors.response.use((res: AxiosResponse) => {
  switch (res.status) {
    case 200:
      return res.data

    default:
      handleError(res)
      throw new Error()
  }
}, err)

export const get = <R>(url: string, params?: Record<string, any>) => {
  return <Promise<R>>service.get<R>(url, { params })
}
export const post = <R>(url: string, data?: any, config?: AxiosRequestConfig) => {
  return <Promise<R>>service.post<R>(url, data, config)
}

export const isRequestOutcomeUnknown = (error: unknown) =>
  axios.isAxiosError(error) && !error.response

// The engine answers rejected operations with { status: 'fail', message } and an HTTP error
// status; the message is the only operator-facing explanation (for example a restore refused
// because the source job is still running), so callers append it to their generic failure text.
export const requestFailureMessage = (error: unknown): string | undefined => {
  if (!axios.isAxiosError(error)) return undefined
  const message = (error.response?.data as { message?: unknown } | undefined)?.message
  return typeof message === 'string' && message.trim() ? message.trim() : undefined
}

export { service as axios }
