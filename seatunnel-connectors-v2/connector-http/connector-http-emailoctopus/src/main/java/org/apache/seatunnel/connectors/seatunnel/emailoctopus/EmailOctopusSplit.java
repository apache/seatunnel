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
package org.apache.seatunnel.connectors.seatunnel.emailoctopus;

import org.apache.seatunnel.api.source.SourceSplit;

/**
 * Records collection, one-based native page and published suffix coordinates.
 *
 * <p>Neither credential-bearing pagination links nor raw response records are serialized.
 */
final class EmailOctopusSplit implements SourceSplit {
    private static final long serialVersionUID = 1L;
    final String scope;
    int resourceIndex, pageCount, pageNumber = 1, row;
    String digest;

    EmailOctopusSplit(String scope) {
        this.scope = scope;
    }

    @Override
    public String splitId() {
        return "emailoctopus-account-scan";
    }
    /**
     * Rejects changed account scopes and inconsistent numeric positions before any request.
     *
     * <p>Terminal state contains no page-local publication or continuation progress.
     */
    void validate(EmailOctopusConfig config) {
        if (!config.scope.equals(scope)
                || resourceIndex < 0
                || resourceIndex > config.resources.size()
                || pageCount < 0
                || pageCount > config.maxPages
                || pageNumber < 1
                || row < 0
                || row >= config.pageSize
                || digest != null && !digest.matches("[A-Za-z0-9_-]{43}")
                || (row == 0) != (digest == null))
            throw EmailOctopusConfig.invalid("checkpoint scope or position");
        if (resourceIndex == config.resources.size()) {
            if (pageCount != 0 || pageNumber != 1 || row != 0)
                throw EmailOctopusConfig.invalid("terminal checkpoint");
        } else if (pageNumber != (long) pageCount + 1)
            throw EmailOctopusConfig.invalid("checkpoint native page");
    }

    EmailOctopusSplit copy() {
        EmailOctopusSplit copy = new EmailOctopusSplit(scope);
        copy.resourceIndex = resourceIndex;
        copy.pageCount = pageCount;
        copy.pageNumber = pageNumber;
        copy.row = row;
        copy.digest = digest;
        return copy;
    }
}
