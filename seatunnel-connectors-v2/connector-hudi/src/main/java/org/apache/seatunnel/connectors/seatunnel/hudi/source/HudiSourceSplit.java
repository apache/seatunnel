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

import org.apache.seatunnel.api.source.SourceSplit;

import lombok.AllArgsConstructor;
import lombok.Getter;
import lombok.ToString;

/** One base file of the planned snapshot. */
@Getter
@ToString
@AllArgsConstructor
public class HudiSourceSplit implements SourceSplit {

    private static final long serialVersionUID = 1L;

    private final String filePath;

    /** Position in the path-ordered plan, used to spread the files evenly over the readers. */
    private final int index;

    /** Identifies the table schema that the job was built with when the file was planned. */
    private final String schemaFingerprint;

    @Override
    public String splitId() {
        return filePath;
    }
}
