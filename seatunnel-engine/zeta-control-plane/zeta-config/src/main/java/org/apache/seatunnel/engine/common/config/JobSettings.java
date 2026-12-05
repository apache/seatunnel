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

package org.apache.seatunnel.engine.common.config;

import org.apache.seatunnel.api.common.JobContext;
import org.apache.seatunnel.api.options.EnvCommonOptions;

import lombok.AccessLevel;
import lombok.Data;
import lombok.Getter;
import lombok.Setter;

import java.io.Serializable;
import java.util.HashMap;
import java.util.Map;

/** Job name, execution context and environment options used to plan and deploy a job. */
@Data
public class JobSettings implements Serializable {
    private static final long serialVersionUID = 1L;

    private String name = EnvCommonOptions.JOB_NAME.defaultValue();
    private JobContext jobContext;

    private Map<String, Object> envOptions = new HashMap<>();

    // These fields are intentionally not part of the serialized JobConfig contract. The parser
    // converts a trusted local CLI request into internal task options after user env options have
    // been loaded and sanitized.
    @Getter(AccessLevel.PACKAGE)
    @Setter(AccessLevel.PACKAGE)
    private transient boolean dryRunSample;

    @Getter(AccessLevel.PACKAGE)
    @Setter(AccessLevel.PACKAGE)
    private transient int dryRunSampleLimit = SampleDryRunOptions.DEFAULT_LIMIT;

    @Getter(AccessLevel.PACKAGE)
    @Setter(AccessLevel.PACKAGE)
    private transient boolean dryRunSamplePrintData;
}
