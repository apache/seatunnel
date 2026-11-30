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

package org.apache.seatunnel.engine.server.checkpoint;

import org.apache.seatunnel.engine.core.dag.actions.Action;

import lombok.AllArgsConstructor;
import lombok.EqualsAndHashCode;
import lombok.Getter;
import lombok.NoArgsConstructor;
import lombok.Setter;
import lombok.ToString;

import java.io.Serializable;

@ToString
@Setter
@Getter
@AllArgsConstructor
@NoArgsConstructor
@EqualsAndHashCode
public class ActionStateKey implements Serializable {
    private static final String COMMIT_INFO_SUFFIX = " - commit info";

    private String name;

    public static ActionStateKey of(Action action) {
        return new ActionStateKey("ActionStateKey - " + action.getName());
    }

    /**
     * The key of the commit information a sink with a restorable committer stores in each
     * checkpoint, next to its writer state under {@link #of(Action)}.
     */
    public static ActionStateKey ofCommitInfo(Action sinkAction) {
        return new ActionStateKey("ActionStateKey - " + sinkAction.getName() + COMMIT_INFO_SUFFIX);
    }

    /**
     * Whether the key was made by {@link #ofCommitInfo(Action)}. A static helper rather than a
     * bean-style method, so the key's serialized forms gain no property.
     */
    public static boolean isCommitInfoKey(ActionStateKey key) {
        return key.getName() != null && key.getName().endsWith(COMMIT_INFO_SUFFIX);
    }
}
