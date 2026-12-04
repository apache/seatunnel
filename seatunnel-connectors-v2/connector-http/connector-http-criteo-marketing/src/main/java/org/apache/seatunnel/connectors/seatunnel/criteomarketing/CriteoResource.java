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
package org.apache.seatunnel.connectors.seatunnel.criteomarketing;

/**
 * Names the supported Criteo Marketing resources and their stable read endpoints.
 *
 * <p>The report is a bounded series of dated requests. Ad sets use one unpaginated search.
 */
enum CriteoResource {
    REPORT("ad_spend_daily", "/2026-07/statistics/report"),
    ADSETS("adsets", "/2026-07/marketing-solutions/ad-sets/search");

    final String key;
    final String path;

    CriteoResource(String key, String path) {
        this.key = key;
        this.path = path;
    }
}
