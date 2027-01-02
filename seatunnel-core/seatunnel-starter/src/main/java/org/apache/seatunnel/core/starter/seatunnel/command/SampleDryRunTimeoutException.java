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

package org.apache.seatunnel.core.starter.seatunnel.command;

import org.apache.seatunnel.core.starter.exception.CommandExecuteException;
import org.apache.seatunnel.engine.common.job.JobStatus;

import java.time.Duration;

/**
 * Thrown when a sample dry-run does not finish within {@code --sample-timeout}. The local job has
 * been asked to cancel before this is thrown; {@link #getFinalStatus()} is the status the job
 * reached within the cancellation grace period, or {@code null} when it was still ending.
 */
public class SampleDryRunTimeoutException extends CommandExecuteException {

    private final Duration timeout;
    private final JobStatus finalStatus;

    public SampleDryRunTimeoutException(Duration timeout, JobStatus finalStatus) {
        super(buildMessage(timeout, finalStatus));
        this.timeout = timeout;
        this.finalStatus = finalStatus;
    }

    public Duration getTimeout() {
        return timeout;
    }

    public JobStatus getFinalStatus() {
        return finalStatus;
    }

    private static String buildMessage(Duration timeout, JobStatus finalStatus) {
        return String.format(
                "Sample dry-run did not finish within %d seconds: the sources did not reach the row"
                        + " limit or their natural end, so the local job was cancelled (final status: %s).",
                timeout.getSeconds(),
                finalStatus == null ? "still ending when the client gave up waiting" : finalStatus);
    }
}
