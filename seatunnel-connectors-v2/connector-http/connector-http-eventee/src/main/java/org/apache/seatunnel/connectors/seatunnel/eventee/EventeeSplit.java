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
package org.apache.seatunnel.connectors.seatunnel.eventee;

import org.apache.seatunnel.api.source.SourceSplit;

/**
 * Saves the response-group position and a fingerprinted publication suffix.
 *
 * <p>No authentication token, provider record, certificate or fictitious page cursor is retained.
 */
final class EventeeSplit implements SourceSplit {
    private static final long serialVersionUID = 1L;
    final String scope;
    int resourceIndex, row;
    String digest;

    EventeeSplit(String scope) {
        this.scope = scope;
    }

    @Override
    public String splitId() {
        return "eventee";
    }

    void validate(EventeeConfig config) {
        if (!config.scope.equals(scope)
                || resourceIndex < 0
                || resourceIndex > config.groups.size()
                || row < 0
                || row >= config.maxRows
                || (row == 0) != (digest == null)
                || digest != null && !digest.matches("[A-Za-z0-9_-]{43}")
                || resourceIndex == config.groups.size() && row != 0)
            throw EventeeConfig.invalid("checkpoint scope or publication position");
    }

    EventeeSplit copy() {
        EventeeSplit copy = new EventeeSplit(scope);
        copy.resourceIndex = resourceIndex;
        copy.row = row;
        copy.digest = digest;
        return copy;
    }
}
