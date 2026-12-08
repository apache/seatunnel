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

package org.apache.seatunnel.common.config;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.File;
import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.HashSet;
import java.util.Set;

import static org.junit.jupiter.api.Assertions.assertEquals;

public class CommonTest {

    static {
        Common.setDeployMode(DeployMode.CLIENT);
    }

    @Test
    public void appLibDir() {
        assertEquals(
                Common.appRootDir().toString() + File.separator + "starter",
                Common.appStarterDir().toString());
    }

    @Test
    public void pluginTarFile() {
        assertEquals(
                Common.appRootDir().toString() + File.separator + "plugins.tar.gz",
                Common.pluginTarball().toString());
    }

    @Test
    public void externalJobsReceiveOnlyUserLibraries(@TempDir Path home) throws IOException {
        Path lib = Files.createDirectory(home.resolve("lib"));
        Path driver = Files.createFile(lib.resolve("jdbc.jar"));
        Path custom = Files.createDirectory(lib.resolve("custom"));
        Path extension = Files.createFile(custom.resolve("seatunnel-engine-extension.jar"));
        Path userEngineJar = Files.createFile(lib.resolve("seatunnel-engine-extension-1.0.jar"));
        Files.createFile(lib.resolve("seatunnel-engine-rocksdbjni-9.10.0.jar"));
        Files.createFile(
                lib.resolve("seatunnel-engine-store-hazelcast-imap-file-3.1.1-SNAPSHOT.jar"));
        Files.createFile(lib.resolve("imap-storage-file-3.1.1-SNAPSHOT.jar"));
        Files.createFile(lib.resolve("checkpoint-storage-local-file-3.1.1-SNAPSHOT.jar"));
        Files.createFile(lib.resolve("checkpoint-storage-hdfs-3.1.1-SNAPSHOT.jar"));
        Files.createFile(
                lib.resolve("seatunnel-engine-cluster-hazelcast-3.1.1-SNAPSHOT-vendor.jar"));
        String original = Common.getSeaTunnelHome();
        try {
            Common.setSeaTunnelHome(home.toString());
            assertEquals(
                    Set.of(driver, extension, userEngineJar), new HashSet<>(Common.getLibJars()));
        } finally {
            Common.setSeaTunnelHome(original);
        }
    }
}
