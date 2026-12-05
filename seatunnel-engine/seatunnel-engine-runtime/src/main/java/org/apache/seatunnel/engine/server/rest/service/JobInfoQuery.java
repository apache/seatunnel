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

package org.apache.seatunnel.engine.server.rest.service;

import org.apache.seatunnel.shade.com.fasterxml.jackson.databind.node.ArrayNode;
import org.apache.seatunnel.shade.com.fasterxml.jackson.databind.node.ObjectNode;

/** Reads the REST job views from the member that holds the authoritative state. */
public interface JobInfoQuery {
    /** Returns job details, including the existing found=false response for an unknown job. */
    ObjectNode getJobInfoJson(Long jobId);

    /** Lists running jobs with their detailed metrics. */
    ArrayNode getRunningJobsJson();

    /** Lists running jobs without loading their DAGs or metrics. */
    ArrayNode getRunningJobsSummaryJson();

    /** Lists retained jobs in the requested state, newest first. An empty state matches all. */
    ArrayNode getJobsByStateJson(String state);

    /** Returns the requested slice and the total before slicing on the same member. */
    JobInfoService.JobPage getJobsByStateJson(String state, int start, int rows);
}
