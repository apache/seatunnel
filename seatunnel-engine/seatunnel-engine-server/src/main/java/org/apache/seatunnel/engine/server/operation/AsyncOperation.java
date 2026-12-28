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

package org.apache.seatunnel.engine.server.operation;

import org.apache.seatunnel.engine.cluster.exception.RetryableClusterException;
import org.apache.seatunnel.engine.common.exception.SeaTunnelEngineException;
import org.apache.seatunnel.engine.common.utils.ExceptionUtil;
import org.apache.seatunnel.engine.common.utils.PassiveCompletableFuture;
import org.apache.seatunnel.engine.server.SeaTunnelServer;
import org.apache.seatunnel.engine.server.serializable.ClientToServerOperationDataSerializerHook;

import com.hazelcast.nio.serialization.HazelcastSerializationException;
import com.hazelcast.nio.serialization.IdentifiedDataSerializable;
import com.hazelcast.spi.impl.operationservice.ExceptionAction;
import com.hazelcast.spi.impl.operationservice.Operation;

import static com.hazelcast.spi.impl.operationservice.ExceptionAction.THROW_EXCEPTION;

/**
 * Base class for async operations. Handles registration/deregistration of operations from live
 * registry, exception handling and peeling and logging of exceptions
 */
public abstract class AsyncOperation extends Operation implements IdentifiedDataSerializable {

    @Override
    public void beforeRun() {
        SeaTunnelServer service = getService();
        service.getLiveOperationRegistry().register(this);
    }

    @Override
    public final void run() {
        PassiveCompletableFuture<?> future;
        try {
            future = doRun();
        } catch (Exception e) {
            logError(e);
            doSendResponse(e);
            return;
        }
        future.whenComplete(
                (r, f) -> {
                    try {
                        doSendResponse(f != null ? ExceptionUtil.peel(f) : r);
                    } catch (Throwable callbackFailure) {
                        getLogger().severe("Exception during operation callback", callbackFailure);
                    }
                });
    }

    protected abstract PassiveCompletableFuture<?> doRun() throws Exception;

    @Override
    public final boolean returnsResponse() {
        return false;
    }

    @Override
    public final Object getResponse() {
        throw new UnsupportedOperationException();
    }

    private void doSendResponse(Object value) {
        try {
            final SeaTunnelServer service = getService();
            service.getLiveOperationRegistry().deregister(this);
        } finally {
            try {
                sendResponse(value);
            } catch (Exception e) {
                Throwable ex = ExceptionUtil.peel(e);
                if (value instanceof Throwable && ex instanceof HazelcastSerializationException) {
                    // Some exceptions are not serializable. When sending an exception as a
                    // response fails, the response is never sent and the operation hangs.
                    // To prevent this from happening, replace the exception with
                    // another exception that can be serialized.
                    sendResponse(
                            new SeaTunnelEngineException(ExceptionUtil.stackTraceToString(ex)));
                } else {
                    throw e;
                }
            }
        }
    }

    @Override
    public ExceptionAction onInvocationException(Throwable throwable) {
        if (ExceptionUtil.isRestartableException(throwable)
                || throwable instanceof RetryableClusterException) {
            return THROW_EXCEPTION;
        }
        return super.onInvocationException(throwable);
    }

    @Override
    public final int getFactoryId() {
        return ClientToServerOperationDataSerializerHook.FACTORY_ID;
    }
}
