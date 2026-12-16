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

package org.apache.seatunnel.connectors.seatunnel.easysearch.source;

import lombok.Getter;

import java.io.Serializable;
import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

@Getter
public class EasysearchSourceState implements Serializable {
    private static final long serialVersionUID = 5807217062829745160L;
    private boolean shouldEnumerate;
    private Map<Integer, List<EasysearchSourceSplit>> pendingSplit;
    private int assignCount;

    public EasysearchSourceState(
            boolean shouldEnumerate, Map<Integer, List<EasysearchSourceSplit>> pendingSplit) {
        this(shouldEnumerate, pendingSplit, 0);
    }

    public EasysearchSourceState(
            boolean shouldEnumerate,
            Map<Integer, List<EasysearchSourceSplit>> pendingSplit,
            int assignCount) {
        this.shouldEnumerate = shouldEnumerate;
        this.pendingSplit = copyPendingSplits(pendingSplit);
        this.assignCount = assignCount;
    }

    private static Map<Integer, List<EasysearchSourceSplit>> copyPendingSplits(
            Map<Integer, List<EasysearchSourceSplit>> pendingSplit) {
        if (pendingSplit == null || pendingSplit.isEmpty()) {
            return Collections.emptyMap();
        }
        Map<Integer, List<EasysearchSourceSplit>> copy = new HashMap<>(pendingSplit.size());
        for (Map.Entry<Integer, List<EasysearchSourceSplit>> entry : pendingSplit.entrySet()) {
            List<EasysearchSourceSplit> splits = entry.getValue();
            if (splits != null) {
                copy.put(entry.getKey(), Collections.unmodifiableList(new ArrayList<>(splits)));
            }
        }
        return Collections.unmodifiableMap(copy);
    }
}
