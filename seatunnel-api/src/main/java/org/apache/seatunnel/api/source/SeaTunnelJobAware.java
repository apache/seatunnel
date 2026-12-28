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

package org.apache.seatunnel.api.source;

import org.apache.seatunnel.api.common.JobContext;
import org.apache.seatunnel.api.configuration.RuntimeJobConfig;

/** This interface defines the runtime environment of the SeaTunnel job. */
public interface SeaTunnelJobAware {

    default void setJobContext(JobContext jobContext) {
        // nothing
    }

    /**
     * Called during graph construction with the complete submitted configuration. Plugins needing
     * runtime access should retain the view in a non-transient field and pass it to their readers
     * or writers. The view can contain credentials. Never log it or put it in records or state.
     */
    default void setRuntimeJobConfig(RuntimeJobConfig config) {
        // Legacy plugins need no configuration payload.
    }
}
