/*
 * Licensed to the Apache Software Foundation (ASF) under one or more
 * contributor license agreements. See the NOTICE file distributed with
 * this work for additional information regarding copyright ownership.
 * The ASF licenses this file to You under the Apache License, Version 2.0
 * (the "License"); you may not use this file except in compliance with
 * the License. You may obtain a copy of the License at
 *
 *    http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package org.apache.seatunnel.engine.checkpoint.storage.hdfs;

import org.apache.seatunnel.engine.checkpoint.storage.exception.CheckpointStorageException;

import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.fs.FileSystem;
import org.apache.hadoop.hdfs.protocol.proto.ClientNamenodeProtocolProtos.ClientNamenodeProtocol;
import org.apache.hadoop.hdfs.protocol.proto.ClientNamenodeProtocolProtos.GetFileInfoResponseProto;
import org.apache.hadoop.hdfs.protocolPB.ClientNamenodeProtocolPB;
import org.apache.hadoop.ipc.ProtobufRpcEngine;
import org.apache.hadoop.ipc.RPC;
import org.apache.hadoop.ipc.Server;
import org.apache.hadoop.minikdc.MiniKdc;
import org.apache.hadoop.security.UserGroupInformation;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.api.parallel.Isolated;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import com.github.stefanbirkner.systemlambda.Statement;

import java.io.File;
import java.security.PrivilegedExceptionAction;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.atomic.AtomicReference;

import static com.github.stefanbirkner.systemlambda.SystemLambda.restoreSystemProperties;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

@Isolated
class KerberosCheckpointStorageTest {

    @TempDir private File root;
    private MiniKdc kdc;

    @Test
    void rejectsPluginGroupMappingBeforeEnablingKerberos() {
        Map<String, String> config =
                Map.of(
                        "storage.type", "hdfs",
                        "fs.defaultFS", "hdfs://localhost:8020",
                        "kerberosPrincipal", "alice@EXAMPLE.COM",
                        "kerberosKeytabFilePath", "missing.keytab",
                        "seatunnel.hadoop.hadoop.security.group.mapping", "custom.GroupProvider");
        CheckpointStorageException failure =
                assertThrows(
                        CheckpointStorageException.class,
                        () -> new HdfsStorageFactory().create(config));
        assertTrue(failure.getMessage().contains("hadoop.security.group.mapping"));
        assertTrue(failure.getMessage().contains("core-site.xml"));
        assertFalse(UserGroupInformation.isSecurityEnabled());
    }

    @ParameterizedTest
    @ValueSource(booleans = {true, false})
    void testHdfsClientsKeepTheirOwnLogin(boolean disableCache) throws Exception {
        withKdc(() -> checkClientIdentities(disableCache));
    }

    @Test
    void testSharedMappingsOnAuthenticatedHdfsRequests() throws Exception {
        withKdc(this::checkHdfsRequests);
    }

    private void withKdc(Statement scenario) throws Exception {
        UserGroupInformation login = UserGroupInformation.getLoginUser();
        kdc = new MiniKdc(MiniKdc.createConf(), root);
        restoreSystemProperties(
                () -> {
                    try {
                        kdc.start();
                        scenario.execute();
                        assertSame(login, UserGroupInformation.getLoginUser());
                    } finally {
                        UserGroupInformation.reset();
                        UserGroupInformation.setLoginUser(login);
                        kdc.stop();
                    }
                });
    }

    private void checkClientIdentities(boolean disableCache) throws Exception {
        UserGroupInformation login = UserGroupInformation.getLoginUser();
        HdfsStorageFactory factory = new HdfsStorageFactory();
        Map<String, String> firstConfig = config("alice", disableCache);
        Map<String, String> secondConfig = config("bob", disableCache);
        HdfsStorage first = (HdfsStorage) factory.create(firstConfig);
        // DistributedFileSystem derives the home directory from its DFSClient's captured UGI.
        try (FileSystem alice = first.fs) {
            assertEquals("checkpoint_alice", alice.getHomeDirectory().getName());
            assertSame(login, UserGroupInformation.getLoginUser());

            // Fail in DistributedFileSystem.initialize after Bob has authenticated.
            Map<String, String> invalid = new HashMap<>(secondConfig);
            invalid.put("fs.defaultFS", "hdfs:///");
            CheckpointStorageException failure =
                    assertThrows(CheckpointStorageException.class, () -> factory.create(invalid));
            assertTrue(failure.getCause().getMessage().contains("Incomplete HDFS URI"));
            assertSame(login, UserGroupInformation.getLoginUser());
            assertSame(first, factory.create(firstConfig));

            HdfsStorage second = (HdfsStorage) factory.create(secondConfig);
            try (FileSystem bob = second.fs) {
                assertEquals("checkpoint_bob", bob.getHomeDirectory().getName());
                assertEquals("checkpoint_alice", alice.getHomeDirectory().getName());
                assertSame(login, UserGroupInformation.getLoginUser());
                assertSame(second, factory.create(secondConfig));
            }
        }
    }

    private void checkHdfsRequests() throws Exception {
        Configuration conf = new Configuration();
        conf.set("hadoop.security.authentication", "kerberos");
        UserGroupInformation.setConfiguration(conf);
        File keytab = new File(root, "nn.keytab");
        kdc.createPrincipal(keytab, "nn/localhost");
        String principal = "nn/localhost@" + kdc.getRealm();
        UserGroupInformation namenode =
                UserGroupInformation.loginUserFromKeytabAndReturnUGI(
                        principal, keytab.getAbsolutePath());
        AtomicReference<UserGroupInformation> caller = new AtomicReference<>();
        RPC.Server server = null;
        try {
            server =
                    namenode.doAs(
                            (PrivilegedExceptionAction<RPC.Server>)
                                    () -> startNameNode(conf, caller));
            String uri = "hdfs://127.0.0.1:" + server.getListenerAddress().getPort();
            Map<String, String> alice = new HashMap<>(config("alice", true));
            Map<String, String> bob = new HashMap<>(config("bob", true));
            for (Map<String, String> client : List.of(alice, bob)) {
                client.put("fs.defaultFS", uri);
                client.put("seatunnel.hadoop.dfs.namenode.kerberos.principal", principal);
            }
            HdfsStorageFactory factory = new HdfsStorageFactory();
            HdfsStorage first = (HdfsStorage) factory.create(alice);
            try (FileSystem ignored = first.fs) {
                first.getFileNames("/first");
                assertEquals(
                        UserGroupInformation.AuthenticationMethod.KERBEROS,
                        caller.get().getAuthenticationMethod());
                assertEquals("checkpoint_alice", caller.get().getShortUserName());
                assertEquals("writers", caller.get().getPrimaryGroupName());

                String mapping = "seatunnel.hadoop.hadoop.security.auth_to_local";
                bob.put(mapping, "DEFAULT");
                CheckpointStorageException failure =
                        assertThrows(CheckpointStorageException.class, () -> factory.create(bob));
                assertTrue(failure.getMessage().contains("hadoop.security.auth_to_local"));
                assertTrue(failure.getMessage().contains("core-site.xml"));
                bob.put(mapping, conf.get("hadoop.security.auth_to_local"));

                HdfsStorage second = (HdfsStorage) factory.create(bob);
                try (FileSystem ignoredSecond = second.fs) {
                    second.getFileNames("/second");
                    assertEquals("checkpoint_bob", caller.get().getShortUserName());
                    assertEquals("readers", caller.get().getPrimaryGroupName());
                    first.getFileNames("/first");
                    assertEquals("checkpoint_alice", caller.get().getShortUserName());
                }
            }
        } finally {
            if (server != null) {
                server.stop();
            }
            namenode.logoutUserFromKeytab();
        }
    }

    private RPC.Server startNameNode(
            Configuration conf, AtomicReference<UserGroupInformation> caller) throws Exception {
        // Exercise HDFS over Kerberos RPC with just the NameNode operation used by exists().
        ClientNamenodeProtocolPB protocol = mock(ClientNamenodeProtocolPB.class);
        when(protocol.getFileInfo(any(), any()))
                .thenAnswer(
                        call -> {
                            caller.set(Server.getRemoteUser());
                            return GetFileInfoResponseProto.getDefaultInstance();
                        });
        RPC.setProtocolEngine(conf, ClientNamenodeProtocolPB.class, ProtobufRpcEngine.class);
        RPC.Server server =
                new RPC.Builder(conf)
                        .setProtocol(ClientNamenodeProtocolPB.class)
                        .setInstance(ClientNamenodeProtocol.newReflectiveBlockingService(protocol))
                        .setBindAddress("127.0.0.1")
                        .setPort(0)
                        .build();
        server.start();
        return server;
    }

    private Map<String, String> config(String name, boolean disableCache) throws Exception {
        File keytab = new File(root, name + ".keytab");
        kdc.createPrincipal(keytab, name);
        return Map.of(
                "storage.type",
                "hdfs",
                "fs.defaultFS",
                "hdfs://127.0.0.1:8020",
                "disable.cache",
                Boolean.toString(disableCache),
                "kerberosPrincipal",
                name + "@" + kdc.getRealm(),
                "kerberosKeytabFilePath",
                keytab.getAbsolutePath());
    }
}
