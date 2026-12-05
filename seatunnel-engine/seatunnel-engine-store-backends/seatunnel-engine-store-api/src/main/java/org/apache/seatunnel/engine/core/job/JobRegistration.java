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

package org.apache.seatunnel.engine.core.job;

/**
 * The submission record retained until the coordinator has completed job cleanup.
 *
 * <p>A successor coordinator reads the original submission time and the encoded deployment from the
 * same record. Reading the timestamp must not require loading connector classes. The selected store
 * determines the persistent representation and preserves it across a change of coordinator.
 */
public interface JobRegistration {
    /**
     * Returns the time at which the coordinator first accepted this submission.
     *
     * @return epoch milliseconds, or {@code null} for a record without an initialization timestamp
     */
    Long getInitializationTimestamp();

    /**
     * Returns the payload accepted at submission. The caller must treat the returned bytes as
     * read-only and decode them with the payload codec bound to the member.
     *
     * @return the complete encoded deployment, or {@code null} for an incomplete legacy record
     */
    byte[] deploymentBytes();
}
