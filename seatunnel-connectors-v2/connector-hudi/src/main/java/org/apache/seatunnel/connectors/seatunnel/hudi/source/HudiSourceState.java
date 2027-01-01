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

package org.apache.seatunnel.connectors.seatunnel.hudi.source;

import lombok.AllArgsConstructor;
import lombok.Getter;

import java.io.Serializable;
import java.util.List;

@Getter
@AllArgsConstructor
public class HudiSourceState implements Serializable {

    private static final long serialVersionUID = 1L;

    /** The commit that the job reads, null for a table without commits. */
    private final String instant;

    /** Identifies the table schema that the job was built with. */
    private final String schemaFingerprint;

    /** The splits that have not been assigned to a reader. */
    private final List<HudiSourceSplit> pendingSplits;

    /** Whether the snapshot was planned, so that a restored job does not read it again. */
    private final boolean planned;
}
