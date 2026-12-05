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

package org.apache.seatunnel.engine.protocol;

import org.apache.seatunnel.engine.cluster.MemberEndpoint;
import org.apache.seatunnel.engine.core.job.ConnectorJarIdentifier;
import org.apache.seatunnel.engine.core.job.ConnectorJarType;
import org.apache.seatunnel.engine.protocol.SchedulingProtocol.Command;
import org.apache.seatunnel.engine.server.execution.TaskGroupLocation;
import org.apache.seatunnel.engine.server.resourcemanager.resource.CPU;
import org.apache.seatunnel.engine.server.resourcemanager.resource.Memory;
import org.apache.seatunnel.engine.server.resourcemanager.resource.ResourceProfile;
import org.apache.seatunnel.engine.server.resourcemanager.resource.SlotAllocation;
import org.apache.seatunnel.engine.server.resourcemanager.resource.SystemLoadInfo;
import org.apache.seatunnel.engine.server.resourcemanager.worker.WorkerResources;

import org.junit.jupiter.api.Test;

import java.io.DataInputStream;
import java.io.IOException;
import java.net.ProtocolException;
import java.util.Arrays;
import java.util.Collections;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;

class SchedulingProtocolTest {
    @Test
    void jarIdentifierPreservesAbsentEmptyAndAssignedKeys() throws IOException {
        for (byte[] key : new byte[][] {null, new byte[0], {1, 2}}) {
            ConnectorJarIdentifier identifier =
                    ConnectorJarIdentifier.of(
                            key,
                            ConnectorJarType.CONNECTOR_PLUGIN_JAR,
                            "test.jar",
                            "/plugins/test.jar");
            int command = Command.INSTALL_JAR.id();
            byte[] frame =
                    MemberRpcFrame.encode(
                            SchedulingProtocol.MAGIC,
                            command,
                            out -> SchedulingProtocol.writeJarId(out, identifier));
            byte[] expected =
                    MemberRpcFrame.encode(
                            SchedulingProtocol.MAGIC,
                            command,
                            out -> {
                                out.writeInt(key == null ? -1 : key.length);
                                if (key != null) {
                                    out.write(key);
                                }
                                out.writeUTF("CONNECTOR_PLUGIN_JAR");
                                out.writeUTF("test.jar");
                                out.writeUTF("/plugins/test.jar");
                            });
            assertArrayEquals(expected, frame);
            MemberRpcFrame.Reader reader = MemberRpcFrame.open(expected, SchedulingProtocol.MAGIC);
            assertEquals(identifier, SchedulingProtocol.readJarId(reader.input()));
            reader.end();
        }
    }

    @Test
    void rejectsInvalidOrTruncatedJarKeyLengths() throws IOException {
        for (int length : new int[] {-2, Integer.MAX_VALUE}) {
            byte[] frame =
                    MemberRpcFrame.encode(
                            SchedulingProtocol.MAGIC,
                            Command.DELETE_JAR.id(),
                            out -> out.writeInt(length));
            MemberRpcFrame.Reader reader = MemberRpcFrame.open(frame, SchedulingProtocol.MAGIC);
            assertThrows(
                    ProtocolException.class, () -> SchedulingProtocol.readJarId(reader.input()));
        }
    }

    @Test
    void replyBelongsToTheRequestedCommandAndConsumesItsCompleteBody() throws Exception {
        int command = SchedulingProtocol.Command.SYNC.id();
        byte[] frame =
                MemberRpcFrame.encode(SchedulingProtocol.MAGIC, command, out -> out.writeLong(42));
        assertEquals(
                Long.valueOf(42),
                MemberRpcFrame.readReply(
                        frame, SchedulingProtocol.MAGIC, command, DataInputStream::readLong));
        assertThrows(
                ProtocolException.class,
                () ->
                        MemberRpcFrame.readReply(
                                frame,
                                SchedulingProtocol.MAGIC,
                                command + 1,
                                in -> {
                                    throw new AssertionError("wrong command decoded");
                                }));
        assertThrows(
                ProtocolException.class,
                () ->
                        MemberRpcFrame.readReply(
                                frame,
                                SchedulingProtocol.MAGIC,
                                command,
                                DataInputStream::readInt));
    }

    @Test
    void cleanupHasStableEngineBytes() throws IOException {
        byte[] golden = {
            0x5a, 0x52, 0x45, 0x53, 0, 1, 0, 8, 0, 0, 0, 0, 0, 0, 0, 1, 0, 0, 0, 2, 0, 0, 0, 0, 0,
            0, 0, 3
        };
        TaskGroupLocation task = new TaskGroupLocation(1, 2, 3);
        assertArrayEquals(
                golden,
                MemberRpcFrame.encode(
                        SchedulingProtocol.MAGIC,
                        Command.CLEAR.id(),
                        out -> SchedulingProtocol.writeGroup(out, task)));
        MemberRpcFrame.Reader in = MemberRpcFrame.open(golden, SchedulingProtocol.MAGIC);
        assertEquals(Command.CLEAR, Command.fromId(in.command()));
        assertEquals(task, SchedulingProtocol.readGroup(in.input()));
        in.end();
        byte[] future = golden.clone();
        future[5] = 2;
        assertThrows(
                ProtocolException.class,
                () -> MemberRpcFrame.open(future, SchedulingProtocol.MAGIC));
        MemberRpcFrame.Reader trailing =
                MemberRpcFrame.open(
                        Arrays.copyOf(golden, golden.length + 1), SchedulingProtocol.MAGIC);
        SchedulingProtocol.readGroup(trailing.input());
        assertThrows(ProtocolException.class, trailing::end);
    }

    @Test
    void preservesReassignedAndAvailableSlots() throws IOException {
        MemberEndpoint worker = new MemberEndpoint("worker-1", 5801);
        ResourceProfile resource = new ResourceProfile(CPU.of(2), Memory.of(4096L));
        WorkerResources profile = new WorkerResources(worker);
        profile.setProfile(resource);
        profile.setUnassignedResource(new ResourceProfile());
        SlotAllocation used = SlotAllocation.create(worker, 1, resource, "second");
        used.assign(92L);
        SlotAllocation free = SlotAllocation.create(worker, 2, resource, "old");
        free.assign(84L);
        free.unassigned();
        profile.setAssignedSlots(new SlotAllocation[] {used});
        profile.setUnassignedSlots(new SlotAllocation[] {free});
        profile.setAttributes(Collections.singletonMap("region", "west"));
        profile.setSystemLoadInfo(new SystemLoadInfo(.75, null));
        byte[] bytes =
                MemberRpcFrame.encode(
                        SchedulingProtocol.MAGIC,
                        Command.HEARTBEAT.id(),
                        out -> SchedulingProtocol.writeWorker(out, profile));
        // A V1 inventory begins with its presence byte, modified UTF-8 host and big-endian port.
        byte[] endpoint = {
            1, 0, 8, 'w', 'o', 'r', 'k', 'e', 'r', '-', '1', 0, 0, 0x16, (byte) 0xa9
        };
        assertArrayEquals(
                endpoint,
                MemberRpcFrame.open(bytes, SchedulingProtocol.MAGIC)
                        .input()
                        .readNBytes(endpoint.length));
        MemberRpcFrame.Reader in = MemberRpcFrame.open(bytes, SchedulingProtocol.MAGIC);
        WorkerResources read = SchedulingProtocol.readWorker(in.input());
        in.end();
        assertEquals(profile.endpoint(), read.endpoint());
        assertEquals(4096L, read.getProfile().getHeapMemory().getBytes());
        assertEquals(profile.getAttributes(), read.getAttributes());
        assertEquals(profile.getSystemLoadInfo(), read.getSystemLoadInfo());
        assertEquals("second", read.getAssignedSlots()[0].getSequence());
        assertThrows(
                UnsupportedOperationException.class, () -> read.getAssignedSlots()[0].assign(2L));
        assertEquals(84L, read.getUnassignedSlots()[0].getOwnerJobID());
        read.getUnassignedSlots()[0].assign(2L, "new");
        assertEquals("new", read.getUnassignedSlots()[0].getSequence());
    }
}
