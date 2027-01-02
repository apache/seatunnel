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

package org.apache.seatunnel.engine.server.diagnostic;

import lombok.AllArgsConstructor;
import lombok.Data;
import lombok.NoArgsConstructor;

import java.io.Serializable;

/** One member of a worker group, as named in the group definition. */
@Data
@NoArgsConstructor
@AllArgsConstructor
public class WorkerGroupMemberDiagnostic implements Serializable {
    private static final long serialVersionUID = 1L;

    /** The worker name: the configured {@code worker-name}, or {@code host:port}. */
    private String name;

    /** False when no registered worker currently owns this name. */
    private boolean registered;

    /** Address of the registered worker that owns the name; absent when not registered. */
    private String address;
}
