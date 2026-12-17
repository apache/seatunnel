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

import org.apache.hadoop.fs.FileSystem;
import org.apache.hadoop.minikdc.MiniKdc;
import org.apache.hadoop.security.UserGroupInformation;

import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.api.parallel.Isolated;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import java.io.File;
import java.util.HashMap;
import java.util.Map;

import static com.github.stefanbirkner.systemlambda.SystemLambda.restoreSystemProperties;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

@Isolated
class KerberosCheckpointStorageTest {

    @ParameterizedTest
    @ValueSource(booleans = {true, false})
    void testHdfsClientsKeepTheirOwnLogin(boolean disableCache, @TempDir File root)
            throws Exception {
        UserGroupInformation login = UserGroupInformation.getLoginUser();
        MiniKdc kdc = new MiniKdc(MiniKdc.createConf(), root);
        restoreSystemProperties(
                () -> {
                    try {
                        kdc.start();
                        checkClientIdentities(kdc, root, login, disableCache);
                    } finally {
                        UserGroupInformation.reset();
                        UserGroupInformation.setLoginUser(login);
                        kdc.stop();
                    }
                });
    }

    private void checkClientIdentities(
            MiniKdc kdc, File root, UserGroupInformation login, boolean disableCache)
            throws Exception {
        HdfsStorageFactory factory = new HdfsStorageFactory();
        Map<String, String> firstConfig = config(kdc, root, "alice", disableCache);
        Map<String, String> secondConfig = config(kdc, root, "bob", disableCache);
        HdfsStorage first = (HdfsStorage) factory.create(firstConfig);
        // DistributedFileSystem derives the home directory from its DFSClient's captured UGI.
        try (FileSystem alice = first.fs) {
            assertEquals("alice", alice.getHomeDirectory().getName());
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
                assertEquals("bob", bob.getHomeDirectory().getName());
                assertEquals("alice", alice.getHomeDirectory().getName());
                assertSame(login, UserGroupInformation.getLoginUser());
                assertSame(second, factory.create(secondConfig));
            }
        }
    }

    private Map<String, String> config(MiniKdc kdc, File root, String name, boolean disableCache)
            throws Exception {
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
