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

package org.apache.seatunnel.architecture.rules;

import org.objectweb.asm.ClassReader;
import org.objectweb.asm.ClassVisitor;
import org.objectweb.asm.FieldVisitor;
import org.objectweb.asm.Opcodes;

import com.tngtech.archunit.core.domain.JavaClass;
import com.tngtech.archunit.core.domain.JavaClasses;
import com.tngtech.archunit.core.domain.JavaModifier;
import com.tngtech.archunit.lang.ArchCondition;
import com.tngtech.archunit.lang.ConditionEvents;
import com.tngtech.archunit.lang.SimpleConditionEvent;

import java.io.IOException;
import java.io.InputStream;
import java.io.Serializable;
import java.io.UncheckedIOException;

import static com.tngtech.archunit.base.DescribedPredicate.describe;
import static com.tngtech.archunit.lang.syntax.ArchRuleDefinition.classes;

/** Keeps the serialized job-state contract in the production engine bytecode checks. */
public final class EngineJobSerializationRules {
    /** Prevents instantiation of the static serialization rules. */
    private EngineJobSerializationRules() {}

    /** Requires concrete serializable job classes to declare a valid static final long UID. */
    public static void check(JavaClasses types) {
        classes()
                .that()
                .resideInAnyPackage(
                        "org.apache.seatunnel.engine.common.job..",
                        "org.apache.seatunnel.engine.core.job..")
                .and(
                        describe(
                                "are concrete serializable classes",
                                EngineJobSerializationRules::isJobState))
                .should(
                        new ArchCondition<JavaClass>("declare a serialVersionUID for job state") {
                            /**
                             * Adds a violation for the job class whose UID is missing or invalid.
                             */
                            @Override
                            public void check(JavaClass type, ConditionEvents events) {
                                if (!hasValidUid(type)) {
                                    events.add(
                                            SimpleConditionEvent.violated(
                                                    type,
                                                    type.getName()
                                                            + " must declare a static final long serialVersionUID other than -1L"));
                                }
                            }
                        })
                .check(types);
    }

    /** Selects concrete classes assignable to Serializable for the job-state rule. */
    private static boolean isJobState(JavaClass type) {
        return !type.isInterface()
                && !type.isEnum()
                && !type.isAnonymousClass()
                && !type.getModifiers().contains(JavaModifier.ABSTRACT)
                && type.isAssignableTo(Serializable.class);
    }

    /**
     * Checks field flags, type and constant value without loading or initializing the job class.
     */
    private static boolean hasValidUid(JavaClass type) {
        class UidVisitor extends ClassVisitor {
            private static final int STATIC_FINAL = Opcodes.ACC_STATIC | Opcodes.ACC_FINAL;
            private boolean valid;

            /** Selects the ASM API level for reading field metadata. */
            UidVisitor() {
                super(Opcodes.ASM9);
            }

            /** Recognizes a static final long UID and rejects a constant value of minus one. */
            @Override
            public FieldVisitor visitField(
                    int access, String name, String descriptor, String signature, Object value) {
                if ("serialVersionUID".equals(name)) {
                    valid =
                            (access & STATIC_FINAL) == STATIC_FINAL
                                    && "J".equals(descriptor)
                                    && !Long.valueOf(-1L).equals(value);
                }
                return null;
            }
        }

        UidVisitor visitor = new UidVisitor();
        try (InputStream bytes =
                type.getSource()
                        .orElseThrow(
                                () ->
                                        new IllegalStateException(
                                                "No class file for " + type.getName()))
                        .getUri()
                        .toURL()
                        .openStream()) {
            new ClassReader(bytes)
                    .accept(
                            visitor,
                            ClassReader.SKIP_CODE
                                    | ClassReader.SKIP_DEBUG
                                    | ClassReader.SKIP_FRAMES);
        } catch (IOException e) {
            throw new UncheckedIOException("Cannot read " + type.getName(), e);
        }
        return visitor.valid;
    }
}
