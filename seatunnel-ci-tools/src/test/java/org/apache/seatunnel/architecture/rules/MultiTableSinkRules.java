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
import org.objectweb.asm.Opcodes;
import org.objectweb.asm.Type;
import org.objectweb.asm.tree.AbstractInsnNode;
import org.objectweb.asm.tree.ClassNode;
import org.objectweb.asm.tree.MethodInsnNode;
import org.objectweb.asm.tree.MethodNode;
import org.objectweb.asm.tree.analysis.Analyzer;
import org.objectweb.asm.tree.analysis.AnalyzerException;
import org.objectweb.asm.tree.analysis.BasicInterpreter;
import org.objectweb.asm.tree.analysis.BasicValue;
import org.objectweb.asm.tree.analysis.Frame;

import com.tngtech.archunit.core.domain.JavaClass;
import com.tngtech.archunit.core.domain.JavaClasses;
import com.tngtech.archunit.core.domain.JavaMethod;
import com.tngtech.archunit.core.domain.JavaModifier;

import java.io.IOException;
import java.io.InputStream;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.stream.Collectors;

import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

/** Interface contracts that the multi-table sink wrapper advertises to the engine. */
public final class MultiTableSinkRules {
    private static final String SINK = "org.apache.seatunnel.api.sink.SeaTunnelSink";
    private static final String MULTI_TABLE_SINK =
            "org.apache.seatunnel.api.sink.SupportMultiTableSink";
    private static final String MULTI_TABLE_WRITER =
            "org.apache.seatunnel.api.sink.SupportMultiTableSinkWriter";
    private static final String SINK_WRITER = "org.apache.seatunnel.api.sink.SinkWriter";
    private static final String WRITER = "L" + SINK_WRITER.replace('.', '/') + ";";
    private static final String CONTEXT = "Lorg/apache/seatunnel/api/sink/SinkWriter$Context;";

    private static final List<String> SINK_INTERFACES =
            Arrays.asList(
                    SINK,
                    "org.apache.seatunnel.api.sink.SupportSchemaEvolutionSink",
                    // Interfaces inherited from SeaTunnelSink.
                    "java.io.Serializable",
                    "org.apache.seatunnel.api.common.PluginIdentifierInterface",
                    "org.apache.seatunnel.api.common.SeaTunnelPluginLifeCycle",
                    "org.apache.seatunnel.api.source.SeaTunnelJobAware");

    private static final List<String> WRITER_INTERFACES =
            Arrays.asList(
                    "org.apache.seatunnel.api.sink.SinkWriter",
                    "org.apache.seatunnel.api.sink.SupportSchemaEvolutionSinkWriter");

    private MultiTableSinkRules() {}

    /** Checks the compiled wrapper for new directly or indirectly implemented interfaces. */
    public static void check(JavaClasses api) {
        checkInterfaces(
                api.get("org.apache.seatunnel.api.sink.multitablesink.MultiTableSink"),
                SINK_INTERFACES);
        checkInterfaces(
                api.get("org.apache.seatunnel.api.sink.multitablesink.MultiTableSinkWriter"),
                WRITER_INTERFACES);
    }

    /**
     * Checks both factory entry points for every concrete sink that advertises multi-table support.
     */
    public static void checkConnectorWriterContracts(JavaClasses classes)
            throws IOException, AnalyzerException {
        WriterFactories factories = new WriterFactories(classes);
        for (JavaClass sink : classes) {
            if (!sink.isAssignableTo(SINK)
                    || !sink.isAssignableTo(MULTI_TABLE_SINK)
                    || sink.getModifiers().contains(JavaModifier.ABSTRACT)) {
                continue;
            }
            factories.check(sink, "createWriter", "(" + CONTEXT + ")" + WRITER);
            factories.check(sink, "restoreWriter", "(" + CONTEXT + "Ljava/util/List;)" + WRITER);
        }
    }

    private static final class WriterFactories {
        private static final BasicValue CAPABLE =
                new BasicValue(Type.getObjectType(MULTI_TABLE_WRITER.replace('.', '/')));
        private static final BasicValue THIS = new BasicValue(Type.getObjectType("<this>"));

        private final JavaClasses classes;
        private final Map<JavaClass, ClassNode> bytecode = new HashMap<>();

        private WriterFactories(JavaClasses classes) {
            this.classes = classes;
        }

        private void check(JavaClass sink, String name, String descriptor)
                throws IOException, AnalyzerException {
            JavaMethod entry = resolve(sink, name, descriptor);
            assertNotNull(entry, () -> sink.getName() + " is missing " + name + descriptor);
            assertTrue(
                    returnsMultiTableWriter(
                            sink, entry, Collections.singletonMap(0, THIS), new HashSet<>()),
                    () ->
                            "Cannot verify that "
                                    + sink.getName()
                                    + "."
                                    + name
                                    + " returns a "
                                    + MULTI_TABLE_WRITER
                                    + " on every return path (implementation: "
                                    + entry.getFullName()
                                    + "). Declare the multi-table writer type on the factory or its delegate.");
        }

        // Start from the erased API method, including javac bridges, to follow the same override
        // or inherited default that MultiTableSink invokes on this concrete connector.
        private static JavaMethod resolve(JavaClass receiver, String name, String descriptor) {
            JavaMethod implementation = null;
            for (JavaMethod method : receiver.getAllMethods()) {
                if (!method.getName().equals(name)
                        || !method.getDescriptor().equals(descriptor)
                        || method.getModifiers().contains(JavaModifier.ABSTRACT)) {
                    continue;
                }
                if (implementation == null
                        || method.getOwner().isAssignableTo(implementation.getOwner().getName())
                        || (implementation.getOwner().isInterface()
                                && !method.getOwner().isInterface())) {
                    implementation = method;
                }
            }
            return implementation;
        }

        private MethodNode methodBody(JavaMethod method) throws IOException {
            JavaClass owner = method.getOwner();
            ClassNode node = bytecode.get(owner);
            if (node == null) {
                node = new ClassNode();
                try (InputStream input = owner.getSource().get().getUri().toURL().openStream()) {
                    new ClassReader(input)
                            .accept(node, ClassReader.SKIP_DEBUG | ClassReader.SKIP_FRAMES);
                }
                bytecode.put(owner, node);
            }
            return node.methods.stream()
                    .filter(
                            m ->
                                    m.name.equals(method.getName())
                                            && m.desc.equals(method.getDescriptor()))
                    .findFirst()
                    .get();
        }

        private boolean returnsMultiTableWriter(
                JavaClass sink,
                JavaMethod method,
                Map<Integer, BasicValue> parameters,
                Set<JavaMethod> visiting)
                throws IOException, AnalyzerException {
            if (method.getRawReturnType().isAssignableTo(MULTI_TABLE_WRITER)) {
                return true;
            }
            if (method.getModifiers().contains(JavaModifier.NATIVE) || !visiting.add(method)) {
                return false;
            }
            try {
                MethodNode body = methodBody(method);
                Frame<BasicValue>[] frames =
                        new Analyzer<>(new WriterTypes(sink, parameters, visiting))
                                .analyze(method.getOwner().getName().replace('.', '/'), body);
                for (int i = 0; i < frames.length; i++) {
                    Frame<BasicValue> frame = frames[i];
                    if (frame != null
                            && body.instructions.get(i).getOpcode() == Opcodes.ARETURN
                            && !CAPABLE.equals(frame.getStack(frame.getStackSize() - 1))) {
                        return false;
                    }
                }
                return true;
            } finally {
                visiting.remove(method);
            }
        }

        // All supporting writer types share one analysis value. A join of two valid implementations
        // keeps the guarantee even when javac stores them in a local declared as SinkWriter.
        private final class WriterTypes extends BasicInterpreter {
            private final JavaClass sink;
            private final Map<Integer, BasicValue> parameters;
            private final Set<JavaMethod> visiting;

            private WriterTypes(
                    JavaClass sink, Map<Integer, BasicValue> parameters, Set<JavaMethod> visiting) {
                super(Opcodes.ASM9);
                this.sink = sink;
                this.parameters = parameters;
                this.visiting = visiting;
            }

            @Override
            public BasicValue newValue(Type type) {
                if (type != null
                        && type.getSort() == Type.OBJECT
                        && classes.contain(type.getClassName())
                        && classes.get(type.getClassName()).isAssignableTo(MULTI_TABLE_WRITER)) {
                    return CAPABLE;
                }
                return super.newValue(type);
            }

            @Override
            public BasicValue newParameterValue(boolean instance, int local, Type type) {
                return parameters.getOrDefault(local, newValue(type));
            }

            @Override
            public BasicValue unaryOperation(AbstractInsnNode insn, BasicValue value)
                    throws AnalyzerException {
                if (insn.getOpcode() == Opcodes.CHECKCAST
                        && (CAPABLE.equals(value) || THIS.equals(value))) {
                    return value;
                }
                return super.unaryOperation(insn, value);
            }

            @Override
            public BasicValue naryOperation(AbstractInsnNode insn, List<? extends BasicValue> args)
                    throws AnalyzerException {
                BasicValue declared = super.naryOperation(insn, args);
                if (!(insn instanceof MethodInsnNode)
                        || !BasicValue.REFERENCE_VALUE.equals(declared)) {
                    return declared;
                }
                MethodInsnNode call = (MethodInsnNode) insn;
                if (call.owner.equals("java/util/Objects") && call.name.equals("requireNonNull")) {
                    return args.get(0);
                }
                // Follow local helpers, static factories and the actual receiver of a default
                // method.
                boolean isStatic = call.getOpcode() == Opcodes.INVOKESTATIC;
                if (!isStatic && !THIS.equals(args.get(0))) {
                    return declared;
                }
                String owner = call.owner.replace('/', '.');
                if (!classes.contain(owner)) {
                    return declared;
                }
                JavaMethod target = resolve(classes.get(owner), call.name, call.desc);
                if (!isStatic
                        && call.getOpcode() != Opcodes.INVOKESPECIAL
                        && (target == null
                                || !target.getModifiers().contains(JavaModifier.PRIVATE))) {
                    target = resolve(sink, call.name, call.desc);
                }
                if (target == null
                        || !target.getRawReturnType().isAssignableTo(SINK_WRITER)
                                && !target.getRawReturnType()
                                        .getName()
                                        .equals("java.lang.Object")) {
                    return declared;
                }
                Map<Integer, BasicValue> locals = new HashMap<>();
                int slot = 0;
                for (BasicValue arg : args) {
                    locals.put(slot, arg);
                    slot += arg.getSize();
                }
                try {
                    return returnsMultiTableWriter(sink, target, locals, visiting)
                            ? CAPABLE
                            : declared;
                } catch (IOException e) {
                    throw new AnalyzerException(insn, "Cannot read " + target.getFullName(), e);
                }
            }
        }
    }

    private static void checkInterfaces(JavaClass type, List<String> supported) {
        List<String> unsupported =
                type.getAllRawInterfaces().stream()
                        .map(JavaClass::getName)
                        .filter(name -> !supported.contains(name))
                        .sorted()
                        .collect(Collectors.toList());
        assertTrue(
                unsupported.isEmpty(),
                () ->
                        type.getSimpleName()
                                + " implements new interfaces: "
                                + unsupported
                                + ". Discuss the new contract on dev@seatunnel.apache.org before updating the supported interfaces.");
    }
}
