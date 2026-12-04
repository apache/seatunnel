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

package org.apache.seatunnel.engine.common.utils;

import org.apache.seatunnel.engine.common.exception.JobNotFoundException;
import org.apache.seatunnel.engine.common.exception.JobRestoreInProgressException;

import org.junit.jupiter.api.Test;

import com.hazelcast.core.HazelcastInstanceNotActiveException;
import com.hazelcast.core.MemberLeftException;
import com.hazelcast.spi.exception.RetryableHazelcastException;
import com.hazelcast.spi.exception.TargetNotMemberException;

import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

public class ExceptionUtilTest {

    @Test
    void throwsCheckedException() {
        Exception exception = new Exception("Checked Exception");
        assertThrows(Exception.class, () -> ExceptionUtil.sneakyThrow(exception));
    }

    @Test
    void throwsUncheckedException() {
        RuntimeException exception = new RuntimeException("Unchecked Exception");
        assertThrows(RuntimeException.class, () -> ExceptionUtil.sneakyThrow(exception));
    }

    @Test
    void throwsError() {
        Error error = new Error("Error");
        assertThrows(Error.class, () -> ExceptionUtil.sneakyThrow(error));
    }

    @Test
    void throwsNullPointerExceptionWhenNull() {
        assertThrows(NullPointerException.class, () -> ExceptionUtil.sneakyThrow(null));
    }

    @Test
    void testIsOperationNeedRetryException_withRetryableHazelcastException() {
        RetryableHazelcastException exception = new RetryableHazelcastException("IMap loading");
        assertTrue(ExceptionUtil.isOperationNeedRetryException(exception));
    }

    @Test
    void testIsOperationNeedRetryException_withWrappedRetryableHazelcastException() {
        Throwable exception =
                new Exception(
                        new RuntimeException(new RetryableHazelcastException("IMap loading")));
        assertTrue(ExceptionUtil.isOperationNeedRetryException(exception));
    }

    @Test
    void testIsOperationNeedRetryException_withNonRetryableException() {
        Exception exception = new Exception("Non-retryable error");
        assertFalse(ExceptionUtil.isOperationNeedRetryException(exception));
    }

    @Test
    void testIsRestartableException_withTopologyFailures() {
        assertTrue(ExceptionUtil.isRestartableException(new MemberLeftException("left")));
        assertTrue(ExceptionUtil.isRestartableException(new TargetNotMemberException("gone")));
        assertTrue(
                ExceptionUtil.isRestartableException(
                        new HazelcastInstanceNotActiveException("shutdown")));
    }

    @Test
    void testIsRestartableException_withNonTopologyFailure() {
        assertFalse(ExceptionUtil.isRestartableException(new RetryableHazelcastException("retry")));
        assertFalse(ExceptionUtil.isRestartableException(new IllegalArgumentException("bad")));
    }

    @Test
    void testIsCausedByFindsABusinessFailureInsideATransportWrapper() {
        Exception wrapper =
                new RuntimeException("invocation", new JobNotFoundException("Job 7 not running"));

        assertTrue(ExceptionUtil.isCausedBy(wrapper, JobNotFoundException.class));
        assertFalse(ExceptionUtil.isCausedBy(wrapper, JobRestoreInProgressException.class));
    }

    @Test
    void testIsCausedByHandlesMissingAndClosingCauseChains() {
        assertFalse(ExceptionUtil.isCausedBy(null, JobNotFoundException.class));
        assertFalse(
                ExceptionUtil.isCausedBy(
                        new RuntimeException("plain"), JobNotFoundException.class));
    }

    @Test
    void testStackTraceToStringKeepsTheFailureAndItsCause() {
        Exception failure =
                new IllegalStateException("outer", new IllegalArgumentException("inner"));

        String trace = ExceptionUtil.stackTraceToString(failure);

        assertTrue(trace.contains("IllegalStateException: outer"));
        assertTrue(trace.contains("Caused by: java.lang.IllegalArgumentException: inner"));
    }
}
