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

package org.apache.seatunnel.api.sink;

import java.util.List;

/**
 * Optional checkpoint state for a {@link SinkAggregatedCommitter}, separate from pending commits.
 */
public interface SupportCommitterState {

    /**
     * Initializes the committer before replay. The engine passes an empty list on a fresh start and
     * skips this call when restoring a legacy checkpoint without committer state.
     */
    void initializeCommitterState(List<String> state);

    /** Returns a non-null snapshot of opaque string entries for the next checkpoint. */
    List<String> snapshotCommitterState();
}
