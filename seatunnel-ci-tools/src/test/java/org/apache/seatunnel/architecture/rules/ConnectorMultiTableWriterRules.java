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
import org.objectweb.asm.Handle;
import org.objectweb.asm.Opcodes;
import org.objectweb.asm.Type;
import org.objectweb.asm.tree.AbstractInsnNode;
import org.objectweb.asm.tree.ClassNode;
import org.objectweb.asm.tree.InvokeDynamicInsnNode;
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
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;

import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

/** Checks writer factories on connectors that advertise multi-table sink support. */
public final class ConnectorMultiTableWriterRules {
    private static final String SINK = "org.apache.seatunnel.api.sink.SeaTunnelSink";
    private static final String MULTI_TABLE_SINK =
            "org.apache.seatunnel.api.sink.SupportMultiTableSink";
    private static final String MULTI_TABLE_WRITER =
            "org.apache.seatunnel.api.sink.SupportMultiTableSinkWriter";
    private static final String SCHEMA_EVOLUTION_SINK =
            "org.apache.seatunnel.api.sink.SupportSchemaEvolutionSink";
    private static final String SCHEMA_EVOLUTION_WRITER =
            "org.apache.seatunnel.api.sink.SupportSchemaEvolutionSinkWriter";
    private static final String MULTI_TABLE_WRAPPER =
            "org.apache.seatunnel.api.sink.multitablesink.MultiTableSink";
    private static final String SINK_FACTORY =
            "org.apache.seatunnel.api.table.factory.TableSinkFactory";
    private static final String SINK_FACTORY_CONTEXT =
            "org.apache.seatunnel.api.table.factory.TableSinkFactoryContext";
    private static final String SINK_WRITER = "org.apache.seatunnel.api.sink.SinkWriter";
    private static final String WRITER = "L" + SINK_WRITER.replace('.', '/') + ";";
    private static final String CONTEXT = "Lorg/apache/seatunnel/api/sink/SinkWriter$Context;";

    private ConnectorMultiTableWriterRules() {}

    /**
     * Enforces declared writer types for Factory-backed sinks and checks both multi-table entry
     * points.
     */
    public static void check(JavaClasses classes, Set<String> registeredFactories)
            throws IOException, AnalyzerException {
        Set<String> declaredWriterSinks = factorySinks(classes, registeredFactories);
        WriterFactories factories = new WriterFactories(classes);
        for (JavaClass sink : classes) {
            if (!sink.isAssignableTo(SINK)) {
                continue;
            }
            boolean multiTable = sink.isAssignableTo(MULTI_TABLE_SINK);
            boolean schemaEvolution =
                    sink.isAssignableTo(SCHEMA_EVOLUTION_SINK)
                            && !sink.getName().equals(MULTI_TABLE_WRAPPER);
            boolean requiresDeclaration = declaredWriterSinks.contains(sink.getName());
            if (requiresDeclaration && (multiTable || schemaEvolution)) {
                checkDeclaredWriter(sink, multiTable, schemaEvolution);
            }
            if (!multiTable
                    || sink.isInterface()
                    || sink.getModifiers().contains(JavaModifier.ABSTRACT)) {
                continue;
            }
            factories.check(sink, "createWriter", "(" + CONTEXT + ")" + WRITER);
            factories.check(sink, "restoreWriter", "(" + CONTEXT + "Ljava/util/List;)" + WRITER);
        }
    }

    private static Set<String> factorySinks(JavaClasses classes, Set<String> providers) {
        Set<String> sinks = new HashSet<>();
        for (String provider : providers) {
            if (!classes.contain(provider)) {
                continue;
            }
            JavaClass factory = classes.get(provider);
            String simpleName = factory.getSimpleName();
            if (factory.isAssignableTo(SINK_FACTORY)
                    && ConnectorSpecificationRules.isCheckedFactory(simpleName)
                    && declaredMethod(factory, "createSink", SINK_FACTORY_CONTEXT).isPresent()) {
                String sink = ConnectorSpecificationRules.sinkClassName(provider, simpleName);
                assertTrue(
                        classes.contain(sink) && classes.get(sink).isAssignableTo(SINK),
                        () -> provider + " has no matching Sink class " + sink);
                sinks.add(sink);
            }
        }
        return sinks;
    }

    private static void checkDeclaredWriter(
            JavaClass sink, boolean multiTable, boolean schemaEvolution) {
        JavaMethod method =
                declaredMethod(sink, "createWriter", SINK_WRITER + "$Context")
                        .orElseThrow(
                                () ->
                                        new AssertionError(
                                                sink.getName()
                                                        + " must declare createWriter(SinkWriter.Context)"
                                                        + " on the Sink or a superclass."));
        if (multiTable) {
            requireReturnType(sink, method, MULTI_TABLE_WRITER);
        }
        if (schemaEvolution) {
            requireReturnType(sink, method, SCHEMA_EVOLUTION_WRITER);
        }
    }

    private static void requireReturnType(JavaClass sink, JavaMethod method, String contract) {
        assertTrue(
                method.getRawReturnType().isAssignableTo(contract),
                () ->
                        sink.getName()
                                + ".createWriter() must declare a return type implementing "
                                + contract
                                + ". Found return type "
                                + method.getRawReturnType().getName()
                                + " in "
                                + method.getFullName()
                                + ".");
    }

    // Match the class/superclass lookup of the previous specification, ignoring javac bridges.
    private static Optional<JavaMethod> declaredMethod(
            JavaClass type, String name, String parameter) {
        for (JavaClass owner : type.getClassHierarchy()) {
            for (JavaMethod method : owner.getMethods()) {
                if (method.getName().equals(name)
                        && !method.getModifiers().contains(JavaModifier.BRIDGE)
                        && method.getRawParameterTypes().size() == 1
                        && method.getRawParameterTypes().get(0).getName().equals(parameter)) {
                    return Optional.of(method);
                }
            }
        }
        return Optional.empty();
    }

    private static final class WriterFactories {
        private static final BasicValue CAPABLE =
                new BasicValue(Type.getObjectType(MULTI_TABLE_WRITER.replace('.', '/')));
        private static final Type SUPPLIER = Type.getObjectType("java/util/function/Supplier");
        private static final BasicValue WRITER_SUPPLIER =
                new BasicValue(Type.getObjectType("<multi-table-writer-supplier>"));
        private static final BasicValue INVALID_WRITER =
                new BasicValue(Type.getObjectType("<invalid-writer>"));
        private static final BasicValue THIS = new BasicValue(Type.getObjectType("<this>"));

        private final JavaClasses classes;
        private final Map<JavaClass, ClassNode> bytecode = new HashMap<>();

        private WriterFactories(JavaClasses classes) {
            this.classes = classes;
        }

        private void check(JavaClass sink, String name, String descriptor)
                throws IOException, AnalyzerException {
            JavaMethod entry = resolve(sink, name, descriptor);
            assertNotNull(
                    entry,
                    () ->
                            "Multi-table Sink "
                                    + sink.getName()
                                    + " must provide an implementation of SeaTunnelSink."
                                    + name
                                    + "().");
            assertTrue(
                    returnsMultiTableWriter(
                            sink, entry, Collections.singletonMap(0, THIS), new HashSet<>()),
                    () ->
                            "Cannot verify the multi-table Writer returned by "
                                    + sink.getName()
                                    + "."
                                    + name
                                    + "(). The resolved implementation is "
                                    + entry.getFullName()
                                    + ". At least one path must return normally, and every normal return"
                                    + " must produce a non-null Writer implementing "
                                    + MULTI_TABLE_WRITER
                                    + ".");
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

        private Optional<MethodNode> methodBody(JavaClass owner, String name, String descriptor)
                throws IOException {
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
                    .filter(method -> method.name.equals(name) && method.desc.equals(descriptor))
                    .findFirst();
        }

        private boolean returnsMultiTableWriter(
                JavaClass sink,
                JavaMethod method,
                Map<Integer, BasicValue> parameters,
                Set<MethodNode> visiting)
                throws IOException, AnalyzerException {
            JavaClass owner = method.getOwner();
            MethodNode body =
                    methodBody(owner, method.getName(), method.getDescriptor())
                            .orElseThrow(
                                    () ->
                                            new IllegalStateException(
                                                    "No bytecode for " + method.getFullName()));
            return analyzesWriterReturn(sink, owner, body, parameters, visiting);
        }

        /** Analyzes a method body, including synthetic lambda bodies omitted by ArchUnit. */
        private boolean analyzesWriterReturn(
                JavaClass sink,
                JavaClass owner,
                MethodNode body,
                Map<Integer, BasicValue> parameters,
                Set<MethodNode> visiting)
                throws AnalyzerException {
            if ((body.access & (Opcodes.ACC_ABSTRACT | Opcodes.ACC_NATIVE)) != 0
                    || !visiting.add(body)) {
                return false;
            }
            try {
                Frame<BasicValue>[] frames =
                        new Analyzer<>(new WriterTypes(sink, parameters, visiting))
                                .analyze(owner.getName().replace('.', '/'), body);
                boolean hasWriterReturn = false;
                for (int i = 0; i < frames.length; i++) {
                    Frame<BasicValue> frame = frames[i];
                    if (frame != null && body.instructions.get(i).getOpcode() == Opcodes.ARETURN) {
                        if (!CAPABLE.equals(frame.getStack(frame.getStackSize() - 1))) {
                            return false;
                        }
                        hasWriterReturn = true;
                    }
                }
                return hasWriterReturn;
            } finally {
                visiting.remove(body);
            }
        }

        // All supporting writer types share one analysis value. A join of two valid implementations
        // keeps the guarantee even when javac stores them in a local declared as SinkWriter.
        private final class WriterTypes extends BasicInterpreter {
            private final JavaClass sink;
            private final Map<Integer, BasicValue> parameters;
            private final Set<MethodNode> visiting;

            private WriterTypes(
                    JavaClass sink, Map<Integer, BasicValue> parameters, Set<MethodNode> visiting) {
                super(Opcodes.ASM9);
                this.sink = sink;
                this.parameters = parameters;
                this.visiting = visiting;
            }

            @Override
            public BasicValue newValue(Type type) {
                if (BasicInterpreter.NULL_TYPE.equals(type)) {
                    return INVALID_WRITER;
                }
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
                        && (CAPABLE.equals(value)
                                || INVALID_WRITER.equals(value)
                                || WRITER_SUPPLIER.equals(value)
                                || THIS.equals(value))) {
                    return value;
                }
                return super.unaryOperation(insn, value);
            }

            @Override
            public BasicValue naryOperation(AbstractInsnNode insn, List<? extends BasicValue> args)
                    throws AnalyzerException {
                BasicValue declared = super.naryOperation(insn, args);
                if (!BasicValue.REFERENCE_VALUE.equals(declared) && !CAPABLE.equals(declared)) {
                    return declared;
                }
                if (insn instanceof InvokeDynamicInsnNode) {
                    if (!SUPPLIER.equals(Type.getReturnType(((InvokeDynamicInsnNode) insn).desc))) {
                        return declared;
                    }
                    return producesWriterSupplier((InvokeDynamicInsnNode) insn, args)
                            ? WRITER_SUPPLIER
                            : INVALID_WRITER;
                }
                if (!(insn instanceof MethodInsnNode)) {
                    return declared;
                }
                MethodInsnNode call = (MethodInsnNode) insn;
                if (call.getOpcode() == Opcodes.INVOKEINTERFACE
                        && SUPPLIER.getInternalName().equals(call.owner)
                        && "get".equals(call.name)) {
                    if (WRITER_SUPPLIER.equals(args.get(0))) {
                        return CAPABLE;
                    }
                    return INVALID_WRITER.equals(args.get(0)) ? INVALID_WRITER : declared;
                }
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
                // A javac bridge can call a covariant implementation that returns null or only
                // throws. Its descriptor alone cannot establish that it returns a usable writer.
                return writerReturn(target, args, insn, declared);
            }

            /** Checks a delegate's return while preserving values supplied by its caller. */
            private BasicValue writerReturn(
                    JavaMethod target,
                    List<? extends BasicValue> args,
                    AbstractInsnNode insn,
                    BasicValue declared)
                    throws AnalyzerException {
                if (target == null
                        || !target.getRawReturnType().isAssignableTo(SINK_WRITER)
                                && !target.getRawReturnType()
                                        .getName()
                                        .equals("java.lang.Object")) {
                    return declared;
                }
                try {
                    return returnsMultiTableWriter(sink, target, argumentLocals(args), visiting)
                            ? CAPABLE
                            : INVALID_WRITER;
                } catch (IOException e) {
                    throw new AnalyzerException(insn, "Cannot read " + target.getFullName(), e);
                }
            }

            /** Recognizes suppliers with a compatible signature or a provable delegate return. */
            private boolean producesWriterSupplier(
                    InvokeDynamicInsnNode call, List<? extends BasicValue> captures)
                    throws AnalyzerException {
                if (!"get".equals(call.name)
                        || !SUPPLIER.equals(Type.getReturnType(call.desc))
                        || !"java/lang/invoke/LambdaMetafactory".equals(call.bsm.getOwner())
                        || call.bsmArgs.length < 3
                        || !(call.bsmArgs[1] instanceof Handle)
                        || !(call.bsmArgs[2] instanceof Type)) {
                    return false;
                }

                // A constructor reference can produce a narrower type than the supplier declares.
                Handle implementation = (Handle) call.bsmArgs[1];
                int kind = implementation.getTag();
                if (kind == Opcodes.H_NEWINVOKESPECIAL) {
                    return CAPABLE.equals(newValue(Type.getObjectType(implementation.getOwner())));
                }
                Type result = Type.getReturnType(implementation.getDesc());
                Type signature = (Type) call.bsmArgs[2];
                boolean typedWriter =
                        CAPABLE.equals(newValue(result))
                                || (signature.getSort() == Type.METHOD
                                        && CAPABLE.equals(newValue(signature.getReturnType())));
                boolean virtual =
                        kind == Opcodes.H_INVOKEVIRTUAL || kind == Opcodes.H_INVOKEINTERFACE;
                // For a bound instance delegate the first capture is its receiver.
                if (result.getSort() != Type.OBJECT
                        || (kind != Opcodes.H_INVOKESTATIC
                                && ((!virtual && kind != Opcodes.H_INVOKESPECIAL)
                                        || captures.isEmpty()
                                        || !THIS.equals(captures.get(0))))) {
                    return typedWriter;
                }
                String ownerName = implementation.getOwner().replace('/', '.');
                if (!classes.contain(ownerName)) {
                    return typedWriter;
                }
                JavaClass owner = classes.get(ownerName);
                try {
                    Optional<MethodNode> target =
                            methodBody(owner, implementation.getName(), implementation.getDesc());
                    if (target.isPresent()) {
                        MethodNode body = target.get();
                        // Private synthetic methods bind to their owner even with a virtual handle.
                        if (!virtual
                                || owner.equals(sink)
                                || (body.access & (Opcodes.ACC_PRIVATE | Opcodes.ACC_FINAL)) != 0) {
                            return analyzesWriterReturn(
                                    sink, owner, body, argumentLocals(captures), visiting);
                        }
                    }
                    return CAPABLE.equals(
                            writerReturn(
                                    resolve(
                                            virtual ? sink : owner,
                                            implementation.getName(),
                                            implementation.getDesc()),
                                    captures,
                                    call,
                                    typedWriter ? CAPABLE : BasicValue.REFERENCE_VALUE));
                } catch (IOException e) {
                    throw new AnalyzerException(
                            call, "Cannot read " + ownerName + "." + implementation.getName(), e);
                }
            }

            /** Maps argument values to JVM local variable slots, including wide primitives. */
            private Map<Integer, BasicValue> argumentLocals(List<? extends BasicValue> arguments) {
                Map<Integer, BasicValue> locals = new HashMap<>();
                int slot = 0;
                for (BasicValue argument : arguments) {
                    locals.put(slot, argument);
                    slot += argument.getSize();
                }
                return locals;
            }
        }
    }
}
