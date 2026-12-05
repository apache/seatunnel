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

package org.apache.seatunnel.engine.serializer.java;

import org.apache.seatunnel.engine.serializer.api.DeploymentPayloadCodec;

import org.apache.commons.io.input.ClassLoaderObjectInputStream;

import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.DataInputStream;
import java.io.DataOutputStream;
import java.io.IOException;
import java.io.ObjectInputStream;
import java.io.ObjectOutputStream;
import java.io.UncheckedIOException;

/**
 * Encodes one Java object stream after the engine's {@code ZDPL} magic and a 16-bit version.
 * Decoding resolves plugin classes with the supplied job loader and installs it as the thread
 * context loader while the object's deserialization hooks run. The enclosing member or recovery
 * service supplies trusted deployment bytes.
 */
public final class JavaDeploymentPayloadCodec implements DeploymentPayloadCodec {
    public static final JavaDeploymentPayloadCodec INSTANCE = new JavaDeploymentPayloadCodec();
    private static final int MAGIC = 0x5a44504c; // ZDPL
    private static final int VERSION = 1;

    private JavaDeploymentPayloadCodec() {}

    /**
     * Returns whether the bytes carry the engine deployment magic, including unsupported versions.
     */
    public static boolean recognizes(byte[] payload) {
        return payload != null
                && payload.length >= Integer.BYTES
                && java.nio.ByteBuffer.wrap(payload).getInt() == MAGIC;
    }

    @Override
    public byte[] encode(Object value) {
        ByteArrayOutputStream buffer = new ByteArrayOutputStream();
        try (DataOutputStream frame = new DataOutputStream(buffer)) {
            frame.writeInt(MAGIC);
            frame.writeShort(VERSION);
            try (ObjectOutputStream objects = new ObjectOutputStream(frame)) {
                objects.writeObject(value);
            }
        } catch (IOException failure) {
            throw new UncheckedIOException("Cannot encode deployment payload", failure);
        }
        return buffer.toByteArray();
    }

    @Override
    public <T> T decode(byte[] payload, Class<T> type, ClassLoader loader) {
        ClassLoader previous = Thread.currentThread().getContextClassLoader();
        ClassLoader selected = loader == null ? previous : loader;
        if (selected == null) {
            selected = JavaDeploymentPayloadCodec.class.getClassLoader();
        }
        try (DataInputStream frame = new DataInputStream(new ByteArrayInputStream(payload))) {
            if (frame.readInt() != MAGIC || frame.readUnsignedShort() != VERSION) {
                throw new IOException("Unrecognized deployment payload format");
            }
            Thread.currentThread().setContextClassLoader(selected);
            try (ObjectInputStream objects = new ClassLoaderObjectInputStream(selected, frame)) {
                return type.cast(objects.readObject());
            }
        } catch (IOException failure) {
            throw new UncheckedIOException(
                    "Cannot decode deployment payload for " + type.getName(), failure);
        } catch (ClassNotFoundException failure) {
            throw new IllegalStateException(
                    "Missing class in the deployment class loader", failure);
        } finally {
            Thread.currentThread().setContextClassLoader(previous);
        }
    }
}
