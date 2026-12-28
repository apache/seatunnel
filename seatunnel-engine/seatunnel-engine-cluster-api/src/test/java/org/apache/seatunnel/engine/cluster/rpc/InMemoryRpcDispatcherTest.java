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

package org.apache.seatunnel.engine.cluster.rpc;

import org.apache.seatunnel.engine.cluster.exception.RpcInvocationException;
import org.apache.seatunnel.engine.cluster.exception.UnknownRpcMethodException;

import org.junit.jupiter.api.Test;

import java.nio.charset.StandardCharsets;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

class InMemoryRpcDispatcherTest {

    private static final RpcMethod ECHO = new RpcMethod("TestService", "echo");

    @Test
    void dispatchesARequestToItsHandler() {
        InMemoryRpcDispatcher dispatcher = new InMemoryRpcDispatcher();
        dispatcher.register(
                ECHO,
                request ->
                        ("echo:" + new String(request, StandardCharsets.UTF_8))
                                .getBytes(StandardCharsets.UTF_8));

        byte[] response = dispatcher.invoke(ECHO, "hello".getBytes(StandardCharsets.UTF_8));

        assertEquals("echo:hello", new String(response, StandardCharsets.UTF_8));
        assertEquals(1, dispatcher.methods().size());
        assertTrue(dispatcher.handler(ECHO).isPresent());
    }

    @Test
    void rejectsDuplicateRegistrations() {
        InMemoryRpcDispatcher dispatcher = new InMemoryRpcDispatcher();
        dispatcher.register(ECHO, request -> request);

        assertThrows(
                IllegalStateException.class, () -> dispatcher.register(ECHO, request -> request));
    }

    @Test
    void rejectsUnknownMethods() {
        InMemoryRpcDispatcher dispatcher = new InMemoryRpcDispatcher();

        UnknownRpcMethodException failure =
                assertThrows(UnknownRpcMethodException.class, () -> dispatcher.invoke(ECHO, null));

        assertEquals("TestService/echo", failure.getMethod());
    }

    @Test
    void wrapsCheckedHandlerFailures() {
        InMemoryRpcDispatcher dispatcher = new InMemoryRpcDispatcher();
        dispatcher.register(
                ECHO,
                request -> {
                    throw new java.io.IOException("transport broke");
                });

        RpcInvocationException failure =
                assertThrows(RpcInvocationException.class, () -> dispatcher.invoke(ECHO, null));

        assertEquals("TestService/echo", failure.getMethod());
        assertTrue(failure.getCause() instanceof java.io.IOException);
    }

    @Test
    void unregistersMethods() {
        InMemoryRpcDispatcher dispatcher = new InMemoryRpcDispatcher();
        dispatcher.register(ECHO, request -> request);

        assertTrue(dispatcher.unregister(ECHO));
        assertFalse(dispatcher.unregister(ECHO));
        assertFalse(dispatcher.handler(ECHO).isPresent());
        assertTrue(dispatcher.methods().isEmpty());
    }

    @Test
    void methodIdentityIsStable() {
        assertEquals(ECHO, new RpcMethod("TestService", "echo"));
        assertEquals("TestService/echo", ECHO.qualifiedName());
        assertArrayEquals(
                ECHO.qualifiedName().getBytes(StandardCharsets.UTF_8),
                new RpcMethod("TestService", "echo")
                        .qualifiedName()
                        .getBytes(StandardCharsets.UTF_8));
    }
}
