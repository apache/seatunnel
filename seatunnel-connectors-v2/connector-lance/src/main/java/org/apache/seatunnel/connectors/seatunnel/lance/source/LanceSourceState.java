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

package org.apache.seatunnel.connectors.seatunnel.lance.source;

import lombok.AllArgsConstructor;
import lombok.Data;

import java.io.Serializable;
import java.util.List;
import java.util.Map;

/**
 * Checkpoint state of the lance split enumerator.
 *
 * <p>{@code datasetVersion} is the version pinned when the job was planned; a restored enumerator
 * keeps generating splits for that version instead of whatever is latest at restore time. {@code
 * enumerationCompleted} records whether fragment discovery has already run; an empty restored queue
 * therefore means "nothing left to do" instead of "never enumerated", which keeps datasets that are
 * empty at planning time from being re-discovered after a failover.
 */
@Data
@AllArgsConstructor
public class LanceSourceState implements Serializable {

    private static final long serialVersionUID = 1L;

    private List<Integer> pendingFragmentIds;

    private Map<Integer, List<LanceSourceSplit>> pendingSplits;

    private int assignCount;

    private long datasetVersion;

    private boolean enumerationCompleted;
}
