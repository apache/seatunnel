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

import org.apache.seatunnel.api.annotation.Experimental;

import java.util.Objects;

/**
 * Identity of one engine RPC method.
 *
 * <p>A method is defined once for both control planes: the Hazelcast side forwards its encoded
 * request to the same handler through an envelope, and the quorum side exposes the same handler as
 * one gRPC method. Keeping the identity transport-neutral is what prevents the engine from writing
 * each node-to-node call twice.
 */
@Experimental
public final class RpcMethod {

    private final String service;
    private final String name;

    /**
     * Creates a method identity.
     *
     * @param service service name, for example {@code CoordinatorService}
     * @param name method name within the service
     */
    public RpcMethod(String service, String name) {
        this.service = requireText(service, "service");
        this.name = requireText(name, "name");
    }

    /** @return service name */
    public String getService() {
        return service;
    }

    /** @return method name within the service */
    public String getName() {
        return name;
    }

    /** @return stable qualified name used as the registry key and on the wire */
    public String qualifiedName() {
        return service + "/" + name;
    }

    /**
     * Parses a qualified name produced by {@link #qualifiedName()}.
     *
     * @param qualifiedName {@code service/name}
     * @return method identity
     * @throws IllegalArgumentException when the name does not have exactly one separator
     */
    public static RpcMethod parse(String qualifiedName) {
        if (qualifiedName == null) {
            throw new IllegalArgumentException("qualifiedName must not be null");
        }
        int separator = qualifiedName.indexOf('/');
        if (separator <= 0 || separator != qualifiedName.lastIndexOf('/')) {
            throw new IllegalArgumentException(
                    "Invalid qualified RPC method name: " + qualifiedName);
        }
        return new RpcMethod(
                qualifiedName.substring(0, separator), qualifiedName.substring(separator + 1));
    }

    @Override
    public boolean equals(Object other) {
        if (this == other) {
            return true;
        }
        if (!(other instanceof RpcMethod)) {
            return false;
        }
        RpcMethod that = (RpcMethod) other;
        return service.equals(that.service) && name.equals(that.name);
    }

    @Override
    public int hashCode() {
        return Objects.hash(service, name);
    }

    @Override
    public String toString() {
        return qualifiedName();
    }

    private static String requireText(String value, String field) {
        if (value == null || value.trim().isEmpty()) {
            throw new IllegalArgumentException(field + " must not be empty");
        }
        return value;
    }
}
