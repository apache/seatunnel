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
package org.apache.seatunnel.connectors.seatunnel.dbt;

import org.apache.seatunnel.api.source.SourceSplit;

/**
 * Stores committed account-scoped resource, offset and page progress.
 *
 * <p>Only a fingerprint and emitted row ordinal are saved for a partially published page.
 */
final class DbtCloudSplit implements SourceSplit {
    private static final long serialVersionUID = 1L;

    final String scope;
    final int resourceIndex;
    final long offset;
    final long total;
    final long afterId;
    final int requests;
    final int published;
    final String fingerprint;

    private DbtCloudSplit(
            String scope,
            int resourceIndex,
            long offset,
            long total,
            long afterId,
            int requests,
            int published,
            String fingerprint) {
        this.scope = scope;
        this.resourceIndex = resourceIndex;
        this.offset = offset;
        this.total = total;
        this.afterId = afterId;
        this.requests = requests;
        this.published = published;
        this.fingerprint = fingerprint;
    }

    static DbtCloudSplit first(DbtCloudConfig options) {
        return new DbtCloudSplit(options.scope, 0, 0, -1, 0, 0, 0, null);
    }

    @Override
    public String splitId() {
        return "dbt-cloud-records";
    }

    boolean terminal(DbtCloudConfig options) {
        return resourceIndex == options.resources.size();
    }

    DbtCloudResource resource(DbtCloudConfig options) {
        return options.resources.get(resourceIndex);
    }

    DbtCloudSplit partial(String pageFingerprint, int count) {
        return new DbtCloudSplit(
                scope, resourceIndex, offset, total, afterId, requests, count, pageFingerprint);
    }

    DbtCloudSplit advance(long nextOffset, long counted, long lastId) {
        if (nextOffset == counted) {
            return new DbtCloudSplit(scope, resourceIndex + 1, 0, -1, 0, requests + 1, 0, null);
        }
        return new DbtCloudSplit(
                scope, resourceIndex, nextOffset, counted, lastId, requests + 1, 0, null);
    }

    void validate(DbtCloudConfig options) {
        if (!options.scope.equals(scope)
                || resourceIndex < 0
                || resourceIndex > options.resources.size()
                || offset < 0
                || offset > (long) options.maxRequests * options.pageSize
                || (offset == 0 ? total != -1 || afterId != 0 : total <= offset || afterId <= 0)
                || requests < 0
                || requests > options.maxRequests
                || published < 0
                || published >= options.pageSize
                || (published > 0) != (fingerprint != null)
                || (fingerprint != null && !fingerprint.matches("[0-9a-f]{64}"))
                || (published > 0 && requests == options.maxRequests)
                || (terminal(options) && (offset != 0 || published != 0))) {
            throw DbtCloudConfig.invalid("checkpoint", "invalid or changed dbt Cloud read scope");
        }
    }
}
