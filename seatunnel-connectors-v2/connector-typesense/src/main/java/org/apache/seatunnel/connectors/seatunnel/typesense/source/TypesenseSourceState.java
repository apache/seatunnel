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

package org.apache.seatunnel.connectors.seatunnel.typesense.source;

import lombok.Getter;

import java.io.Serializable;
import java.util.List;
import java.util.Map;

@Getter
public class TypesenseSourceState implements Serializable {
    private static final long serialVersionUID = -4243324393187167712L;
    private boolean shouldEnumerate;
    private Map<Integer, List<TypesenseSourceSplit>> pendingSplit;
    private int assignCount;

    // Absent (false) in checkpoints that could lose the split during assignment.
    private boolean atomicAssignment = true;

    private Object readResolve() {
        if (!atomicAssignment && !shouldEnumerate && pendingSplit.isEmpty()) {
            // Legacy state cannot distinguish a completed assignment from an in-flight one.
            // Preserve the previous fallback of enumerating the collection on restore.
            return new TypesenseSourceState(true, pendingSplit, 0);
        }
        return this;
    }

    public TypesenseSourceState(
            boolean shouldEnumerate, Map<Integer, List<TypesenseSourceSplit>> pendingSplit) {
        this(shouldEnumerate, pendingSplit, 0);
    }

    public TypesenseSourceState(
            boolean shouldEnumerate,
            Map<Integer, List<TypesenseSourceSplit>> pendingSplit,
            int assignCount) {
        this.shouldEnumerate = shouldEnumerate;
        this.pendingSplit = pendingSplit;
        this.assignCount = assignCount;
    }
}
