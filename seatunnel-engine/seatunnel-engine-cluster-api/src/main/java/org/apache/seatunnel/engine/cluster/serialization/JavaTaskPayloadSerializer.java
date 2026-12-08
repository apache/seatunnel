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

package org.apache.seatunnel.engine.cluster.serialization;

import org.apache.seatunnel.api.annotation.Experimental;
import org.apache.seatunnel.engine.cluster.exception.ClusterException;

import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.ObjectInputStream;
import java.io.ObjectOutputStream;
import java.io.ObjectStreamClass;
import java.util.Objects;

/**
 * {@link TaskPayloadSerializer} backed by Java serialization.
 *
 * <p>This is the quorum control plane's codec: task payloads do not reach the arbitrated metadata,
 * so the engine does not need a second serialization framework for them. Tasks must be {@link
 * java.io.Serializable}; connectors already rely on Java serialization for their state classes.
 */
@Experimental
public final class JavaTaskPayloadSerializer implements TaskPayloadSerializer {

    @Override
    public byte[] serialize(Object payload) {
        Objects.requireNonNull(payload, "payload");
        try (ByteArrayOutputStream bytes = new ByteArrayOutputStream();
                ObjectOutputStream out = new ObjectOutputStream(bytes)) {
            out.writeObject(payload);
            out.flush();
            return bytes.toByteArray();
        } catch (IOException e) {
            throw new ClusterException(
                    "Failed to serialize task payload " + payload.getClass().getName(), e);
        }
    }

    @Override
    public Object deserialize(byte[] payload) {
        Objects.requireNonNull(payload, "payload");
        try (ObjectInputStream in =
                new ContextClassLoaderObjectInputStream(new ByteArrayInputStream(payload))) {
            return in.readObject();
        } catch (IOException | ClassNotFoundException e) {
            throw new ClusterException("Failed to deserialize task payload", e);
        }
    }

    /**
     * Resolves classes through the thread context class loader, which deployment sets to the job
     * class loader so connector classes can be reconstructed from their jars.
     */
    private static final class ContextClassLoaderObjectInputStream extends ObjectInputStream {

        private ContextClassLoaderObjectInputStream(ByteArrayInputStream in) throws IOException {
            super(in);
        }

        @Override
        protected Class<?> resolveClass(ObjectStreamClass desc)
                throws IOException, ClassNotFoundException {
            ClassLoader classLoader = Thread.currentThread().getContextClassLoader();
            if (classLoader != null) {
                try {
                    return Class.forName(desc.getName(), false, classLoader);
                } catch (ClassNotFoundException ignored) {
                    // Fall back to the default resolution, which also handles primitive types.
                }
            }
            return super.resolveClass(desc);
        }
    }
}
