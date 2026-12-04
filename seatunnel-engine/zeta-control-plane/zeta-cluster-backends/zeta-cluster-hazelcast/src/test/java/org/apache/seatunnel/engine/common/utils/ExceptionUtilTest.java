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

import org.apache.seatunnel.engine.cluster.ClusterFailures;
import org.apache.seatunnel.engine.common.exception.JobDefineCheckException;
import org.apache.seatunnel.engine.common.exception.JobNotFoundException;
import org.apache.seatunnel.engine.common.exception.JobRestoreInProgressException;
import org.apache.seatunnel.engine.common.exception.SeaTunnelEngineException;
import org.apache.seatunnel.engine.common.exception.SeaTunnelEngineRetryableException;

import org.junit.jupiter.api.Test;

import com.hazelcast.client.impl.protocol.ClientExceptionFactory;
import com.hazelcast.client.impl.protocol.ClientMessage;
import com.hazelcast.client.impl.protocol.codec.builtin.ErrorsCodec;
import com.hazelcast.core.HazelcastInstanceNotActiveException;
import com.hazelcast.core.OperationTimeoutException;
import com.hazelcast.instance.impl.OutOfMemoryErrorDispatcher;
import com.hazelcast.spi.exception.RetryableException;
import com.hazelcast.spi.exception.RetryableHazelcastException;

import java.util.concurrent.CompletionException;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertSame;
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
    void clientErrorCodesMatch310WireMessages() {
        ClientExceptionFactory writer =
                new ClientExceptionFactory(false, getClass().getClassLoader());
        ClientExceptionFactory reader =
                new ClientExceptionFactory(false, getClass().getClassLoader());
        ExceptionUtil.registerSeaTunnelExceptions(writer);
        ExceptionUtil.registerSeaTunnelExceptions(reader);
        Throwable cause = new IllegalArgumentException("original failure");
        Throwable[] failures = {
            new SeaTunnelEngineException("engine", cause),
            new JobNotFoundException("unknown job", cause),
            new JobDefineCheckException("invalid job", cause),
            new JobRestoreInProgressException("restoring", cause)
        };
        for (int i = 0; i < failures.length; i++) {
            ClientMessage encoded = writer.createExceptionMessage(failures[i]);
            assertEquals(1000 + i, ErrorsCodec.decode(encoded).get(0).getErrorCode());
            Throwable restored = reader.createException(encoded);
            assertEquals(failures[i].getClass(), restored.getClass());
            assertEquals(failures[i].getMessage(), restored.getMessage());
            assertEquals(cause.getClass(), restored.getCause().getClass());
            assertEquals(cause.getMessage(), restored.getCause().getMessage());
        }
    }

    @Test
    void distinguishesOperationRetriesFromTheHazelcastInvocationRetryMarker() {
        HazelcastInstanceNotActiveException stopped = new HazelcastInstanceNotActiveException();
        assertTrue(ClusterFailures.isMemberInactive(stopped));
        assertFalse(ClusterFailures.isMemberInactive(new CompletionException(stopped)));
        assertTrue(ClusterFailures.isOperationRetryable(new CompletionException(stopped)));
        assertTrue(ClusterFailures.isOperationRetryable(new InterruptedException()));
        assertTrue(ClusterFailures.isOperationRetryable(new HazelcastInstanceNotActiveException()));
        assertTrue(ClusterFailures.isOperationRetryable(new OperationTimeoutException("send")));
        assertFalse(
                ClusterFailures.isOperationRetryable(
                        new OperationTimeoutException(
                                "outer timeout", new IllegalArgumentException())));
        SeaTunnelEngineRetryableException coordinatorStarting =
                new SeaTunnelEngineRetryableException("coordinator still starting");
        assertTrue(coordinatorStarting instanceof RetryableException);
        assertFalse(ClusterFailures.isOperationRetryable(coordinatorStarting));
    }

    @Test
    void reportsOnlyDirectOutOfMemoryErrorsToHazelcastBeforeRethrowing() {
        OutOfMemoryError error = new OutOfMemoryError("synthetic OOM");
        int before = OutOfMemoryErrorDispatcher.getOutOfMemoryErrorCount();
        assertSame(error, assertThrows(OutOfMemoryError.class, () -> ExceptionUtil.rethrow(error)));
        assertEquals(before + 1, OutOfMemoryErrorDispatcher.getOutOfMemoryErrorCount());
        SeaTunnelEngineException wrapped =
                assertThrows(
                        SeaTunnelEngineException.class,
                        () -> ExceptionUtil.rethrow(new CompletionException(error)));
        assertSame(error, wrapped.getCause());
        assertEquals(before + 1, OutOfMemoryErrorDispatcher.getOutOfMemoryErrorCount());
    }
}
