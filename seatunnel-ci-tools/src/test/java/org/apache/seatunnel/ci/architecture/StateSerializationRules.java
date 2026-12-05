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

package org.apache.seatunnel.ci.architecture;

import org.objectweb.asm.ClassReader;
import org.objectweb.asm.ClassVisitor;
import org.objectweb.asm.FieldVisitor;
import org.objectweb.asm.Opcodes;

import com.tngtech.archunit.core.domain.JavaClass;
import com.tngtech.archunit.core.domain.JavaField;
import com.tngtech.archunit.core.domain.JavaModifier;
import com.tngtech.archunit.core.domain.JavaParameterizedType;
import com.tngtech.archunit.core.domain.JavaType;
import com.tngtech.archunit.lang.ArchCondition;
import com.tngtech.archunit.lang.ConditionEvents;
import com.tngtech.archunit.lang.SimpleConditionEvent;

import java.io.IOException;
import java.io.InputStream;
import java.io.Serializable;
import java.io.UncheckedIOException;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.util.Optional;
import java.util.stream.Stream;

/** Serialization contracts for stored jobs, CDC state and JDBC configuration. */
final class StateSerializationRules extends ArchCondition<JavaClass> {
    private static final String SOURCE_CONFIG =
            "org.apache.seatunnel.connectors.cdc.base.config.SourceConfig";
    private static final String UID = "serialVersionUID";

    private final Path cdcModules;

    StateSerializationRules(Path cdcModules) {
        super("declare stable serialVersionUIDs for job and connector state");
        this.cdcModules = cdcModules;
    }

    @Override
    public void check(JavaClass type, ConditionEvents events) {
        String pkg = type.getPackageName();
        boolean job =
                inPackage(pkg, "org.apache.seatunnel.engine.common.job")
                        || inPackage(pkg, "org.apache.seatunnel.engine.core.job");
        // CDC submodules use several independent package prefixes.
        boolean stateModule =
                Paths.get(type.getSource().get().getUri()).startsWith(cdcModules)
                        || inPackage(pkg, "org.apache.seatunnel.connectors.seatunnel.jdbc.config");
        if (!job && !stateModule) {
            return;
        }
        if (concreteSerializable(type)
                && (job
                        || type.getSimpleName().endsWith("Config")
                        || type.getSimpleName().endsWith("ConfigFactory")
                        || type.isAssignableTo(SOURCE_CONFIG)
                        || type.isAssignableTo(SOURCE_CONFIG + "$Factory"))) {
            Optional<JavaField> field = declaredUid(type);
            if (!field.isPresent()
                    || !field.get().getRawType().isEquivalentTo(long.class)
                    || !field.get().getModifiers().contains(JavaModifier.STATIC)
                    || !field.get().getModifiers().contains(JavaModifier.FINAL)
                    || hasSentinelUid(type)) {
                events.add(
                        SimpleConditionEvent.violated(
                                type,
                                type.getName()
                                        + " must declare a static final long serialVersionUID different from -1L"));
            }
        }
        if (isConnector(type)) {
            Stream.concat(
                            type.getInterfaces().stream(),
                            type.getSuperclass().map(Stream::of).orElseGet(Stream::empty))
                    .filter(JavaParameterizedType.class::isInstance)
                    .map(JavaParameterizedType.class::cast)
                    .flatMap(parent -> parent.getActualTypeArguments().stream())
                    .filter(
                            argument ->
                                    argument instanceof JavaClass
                                            || argument instanceof JavaParameterizedType)
                    .map(JavaType::toErasure)
                    .filter(
                            t ->
                                    t.getName().startsWith("org.apache.seatunnel.")
                                            && concreteSerializable(t))
                    .filter(t -> !declaredUid(t).isPresent())
                    .forEach(
                            t ->
                                    events.add(
                                            SimpleConditionEvent.violated(
                                                    type,
                                                    type.getName()
                                                            + " binds serializable type "
                                                            + t.getName()
                                                            + " without a declared serialVersionUID")));
        }
    }

    static boolean isConnector(JavaClass type) {
        return type.isAssignableTo("org.apache.seatunnel.api.source.SeaTunnelSource")
                || type.isAssignableTo("org.apache.seatunnel.api.sink.SeaTunnelSink");
    }

    private static boolean inPackage(String actual, String prefix) {
        return actual.equals(prefix) || actual.startsWith(prefix + ".");
    }

    private static boolean concreteSerializable(JavaClass type) {
        return !type.isInterface()
                && !type.isEnum()
                && !type.isAnonymousClass()
                && !type.getModifiers().contains(JavaModifier.ABSTRACT)
                && type.isAssignableTo(Serializable.class);
    }

    private static Optional<JavaField> declaredUid(JavaClass type) {
        return type.getFields().stream().filter(field -> field.getName().equals(UID)).findFirst();
    }

    /**
     * ArchUnit exposes field type and modifiers. Read ConstantValue without initializing the class.
     */
    private static boolean hasSentinelUid(JavaClass type) {
        class UidVisitor extends ClassVisitor {
            boolean sentinel;

            UidVisitor() {
                super(Opcodes.ASM9);
            }

            @Override
            public FieldVisitor visitField(
                    int access, String name, String descriptor, String signature, Object value) {
                if (UID.equals(name)) {
                    sentinel = Long.valueOf(-1L).equals(value);
                }
                return null;
            }
        }
        UidVisitor visitor = new UidVisitor();
        try (InputStream bytes = type.getSource().get().getUri().toURL().openStream()) {
            new ClassReader(bytes)
                    .accept(
                            visitor,
                            ClassReader.SKIP_CODE
                                    | ClassReader.SKIP_DEBUG
                                    | ClassReader.SKIP_FRAMES);
        } catch (IOException e) {
            throw new UncheckedIOException(e);
        }
        return visitor.sentinel;
    }
}
