/*
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements.  See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership.  The ASF licenses this file
 * to you under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance
 * with the License.  You may obtain a copy of the License at
 *
 *   http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing,
 * software distributed under the License is distributed on an
 * "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
 * KIND, either express or implied.  See the License for the
 * specific language governing permissions and limitations
 * under the License.
 *
 */

package org.apache.seatunnel.engine.imap.storage.file.wal.writer;

import org.apache.seatunnel.engine.imap.storage.api.exception.IMapStorageException;
import org.apache.seatunnel.engine.imap.storage.file.bean.IMapFileData;
import org.apache.seatunnel.engine.imap.storage.file.wal.reader.DefaultReader;
import org.apache.seatunnel.engine.serializer.protobuf.ProtoStuffSerializer;

import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.fs.FSDataOutputStream;
import org.apache.hadoop.fs.FileSystem;
import org.apache.hadoop.fs.FilterFileSystem;
import org.apache.hadoop.fs.Path;

import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.IOException;
import java.util.List;
import java.util.concurrent.atomic.AtomicInteger;

public class CloudWriterTest {

    private static final class TestCloudWriter extends CloudWriter {
        @Override
        public String identifier() {
            return "test-cloud";
        }
    }

    private static IMapFileData buildData(String key, String value) {
        return IMapFileData.builder()
                .deleted(false)
                .key(key.getBytes())
                .keyClassName(String.class.getName())
                .value(value.getBytes())
                .valueClassName(String.class.getName())
                .timestamp(System.nanoTime())
                .build();
    }

    @Test
    void testWriteFailureRollsBackBufferAndPreservesPriorRecords(@TempDir java.nio.file.Path tmp)
            throws Exception {
        Configuration conf = new Configuration();
        conf.set("fs.defaultFS", "file:///");
        conf.set("fs.file.impl", "org.apache.hadoop.fs.LocalFileSystem");
        FileSystem localFs = FileSystem.get(conf);

        AtomicInteger createCalls = new AtomicInteger(0);
        FileSystem flakyFs =
                new FilterFileSystem(localFs) {
                    @Override
                    public FSDataOutputStream create(Path f, boolean overwrite) throws IOException {
                        int call = createCalls.incrementAndGet();
                        FSDataOutputStream delegate = super.create(f, overwrite);
                        if (call == 2) {
                            return new FSDataOutputStream(
                                    new java.io.FilterOutputStream(delegate) {
                                        @Override
                                        public void close() throws IOException {
                                            super.close();
                                            throw new IOException("Simulated OSS close reset");
                                        }
                                    },
                                    null);
                        }
                        return delegate;
                    }
                };

        Path parentPath = new Path(tmp.toUri());
        ProtoStuffSerializer serializer = new ProtoStuffSerializer();
        CloudWriter writer = new TestCloudWriter();
        writer.initialize(flakyFs, parentPath, serializer);

        // 1st write succeeds
        writer.write(buildData("k1", "v1"));

        // 2nd write fails on stream close -> throws IMapStorageException and rolls back ByteBuf
        Assertions.assertThrows(
                IMapStorageException.class, () -> writer.write(buildData("k2", "v2")));

        // 3rd write succeeds -> file must contain k1 and k3 (k1 preserved, failed k2 rolled back)
        writer.write(buildData("k3", "v3"));
        writer.close();

        Path walFile = new Path(parentPath, "1_" + IFileWriter.FILE_NAME);
        DefaultReader reader = new DefaultReader();
        reader.initialize(localFs, serializer);
        List<IMapFileData> records = reader.readAllData(walFile);

        Assertions.assertEquals(2, records.size());
        Assertions.assertEquals("k1", new String(records.get(0).getKey()));
        Assertions.assertEquals("k3", new String(records.get(1).getKey()));
    }
}
