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

package org.apache.seatunnel.connectors.seatunnel.elasticsearch.source;

import lombok.Getter;

import java.io.Serializable;
import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

@Getter
public class ElasticsearchSourceState implements Serializable {
    private static final long serialVersionUID = 3883532547289760508L;
    private boolean shouldEnumerate;
    private Map<Integer, List<ElasticsearchSourceSplit>> pendingSplit;

    public ElasticsearchSourceState(
            boolean shouldEnumerate,
            Map<Integer, List<ElasticsearchSourceSplit>> pendingSplit) {
        this.shouldEnumerate = shouldEnumerate;
        this.pendingSplit = copyPendingSplits(pendingSplit);
    }

    private static Map<Integer, List<ElasticsearchSourceSplit>> copyPendingSplits(
            Map<Integer, List<ElasticsearchSourceSplit>> pendingSplit) {
        if (pendingSplit == null || pendingSplit.isEmpty()) {
            return Collections.emptyMap();
        }
        Map<Integer, List<ElasticsearchSourceSplit>> copy = new HashMap<>(pendingSplit.size());
        for (Map.Entry<Integer, List<ElasticsearchSourceSplit>> entry : pendingSplit.entrySet()) {
            List<ElasticsearchSourceSplit> splits = entry.getValue();
            if (splits != null) {
                copy.put(entry.getKey(), Collections.unmodifiableList(new ArrayList<>(splits)));
            }
        }
        return Collections.unmodifiableMap(copy);
    }
}
