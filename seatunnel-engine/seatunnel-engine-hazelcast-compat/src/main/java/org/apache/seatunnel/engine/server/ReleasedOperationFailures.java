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

package org.apache.seatunnel.engine.server;

import org.apache.seatunnel.engine.common.exception.EngineOperationException;
import org.apache.seatunnel.engine.common.exception.JobException;
import org.apache.seatunnel.engine.common.exception.JobExecutionException;
import org.apache.seatunnel.engine.common.exception.JobNotFoundException;
import org.apache.seatunnel.engine.common.exception.JobRestoreInProgressException;
import org.apache.seatunnel.engine.common.exception.MissingJobException;
import org.apache.seatunnel.engine.common.exception.RestoringJobException;
import org.apache.seatunnel.engine.common.exception.SavePointFailedException;
import org.apache.seatunnel.engine.common.exception.SavepointException;
import org.apache.seatunnel.engine.common.exception.SeaTunnelEngineException;
import org.apache.seatunnel.engine.common.utils.PassiveCompletableFuture;
import org.apache.seatunnel.engine.common.utils.concurrent.CompletableFuture;
import org.apache.seatunnel.engine.protocol.MemberClientProtocol.Command;

import java.util.concurrent.CompletionException;
import java.util.concurrent.CompletionStage;
import java.util.concurrent.ExecutionException;

/** Preserves the exceptions encoded by the released client protocol. */
public final class ReleasedOperationFailures {
    private ReleasedOperationFailures() {}

    /** Returns a future with the exception classes understood by code compiled against 3.1. */
    public static <T> PassiveCompletableFuture<T> toWire(CompletionStage<T> source) {
        return toWire(source, null);
    }

    /**
     * Restores the error returned by the corresponding 3.1 SDK operation. Several synchronous
     * operations waited on an executor future and exposed its ExecutionException to old callers.
     * Transport failures retain their own type because no application response was received.
     */
    public static <T> PassiveCompletableFuture<T> toWire(
            CompletionStage<T> source, Command command) {
        CompletableFuture<T> result = new CompletableFuture<>();
        source.whenComplete(
                (value, failure) -> {
                    if (failure == null) {
                        result.complete(value);
                    } else {
                        result.completeExceptionally(toWire(failure, command));
                    }
                });
        return new PassiveCompletableFuture<>(result);
    }

    private static Throwable toWire(Throwable failure, Command command) {
        if (failure instanceof CompletionException && failure.getCause() != null) {
            return toWire(failure.getCause(), command);
        }
        if (!(failure instanceof EngineOperationException)) {
            return failure;
        }
        RuntimeException released = toWire((EngineOperationException) failure);
        if (command == null) {
            return released;
        }
        switch (command) {
            case JOB_INFO:
            case JOB_DETAIL:
            case JOB_CHECKPOINT:
            case LIST_STATUS:
            case UPLOAD:
                return new SeaTunnelEngineException(new ExecutionException(released));
            case JOB_STATUS:
            case JOB_METRICS:
            case RUNNING_METRICS:
                return new RuntimeException(new ExecutionException(released));
            default:
                return released;
        }
    }

    static RuntimeException toWire(EngineOperationException failure) {
        String message = failure.getMessage();
        Throwable cause = failure.getCause() == null ? null : toWire(failure.getCause(), null);
        RuntimeException released;
        if (failure instanceof MissingJobException) {
            released = new JobNotFoundException(message, cause);
        } else if (failure instanceof RestoringJobException) {
            released = new JobRestoreInProgressException(message, cause);
        } else if (failure instanceof JobExecutionException) {
            released = new JobException(message, cause);
        } else if (failure instanceof SavepointException) {
            released = new SavePointFailedException(message, cause);
        } else {
            released = new SeaTunnelEngineException(message, cause);
        }
        released.setStackTrace(failure.getStackTrace());
        return released;
    }
}
