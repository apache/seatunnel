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

/**
 * Resolves the base URL for REST requests.
 *
 * An explicit `VITE_APP_API_BASE` always wins. Without one, the REST endpoints
 * sit next to the page that serves the UI, so the base is the directory of the
 * page path: `''` for `/` and `/console` for `/console/` or
 * `/console/index.html` when the engine runs with a `context-path`.
 */
export const resolveApiBase = (configuredBase: string | undefined, pathname: string): string => {
  if (configuredBase) {
    return configuredBase
  }
  return pathname.substring(0, pathname.lastIndexOf('/'))
}
