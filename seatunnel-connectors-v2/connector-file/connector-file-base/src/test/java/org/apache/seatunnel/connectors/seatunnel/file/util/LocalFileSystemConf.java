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

package org.apache.seatunnel.connectors.seatunnel.file.util;

import org.apache.seatunnel.connectors.seatunnel.file.config.HadoopConf;

import org.apache.hadoop.fs.FSDataInputStream;
import org.apache.hadoop.fs.Path;
import org.apache.hadoop.fs.RawLocalFileSystem;
import org.apache.hadoop.fs.permission.FsPermission;

import java.io.IOException;
import java.io.OutputStream;
import java.nio.file.Files;
import java.nio.file.StandardOpenOption;
import java.util.ArrayList;
import java.util.List;

import static org.apache.hadoop.fs.CommonConfigurationKeysPublic.FS_DEFAULT_NAME_DEFAULT;

public class LocalFileSystemConf {

    /** Uses real local files without requiring Hadoop's native Windows permission utilities. */
    public static LocalConf javaLocalConf() {
        return new LocalConf(FS_DEFAULT_NAME_DEFAULT) {
            @Override
            public String getFsHdfsImpl() {
                return JavaLocalFileSystem.class.getName();
            }
        };
    }

    public static class LocalConf extends HadoopConf {
        private static final String HDFS_IMPL = "org.apache.hadoop.fs.LocalFileSystem";
        private static final String SCHEMA = "file";

        public LocalConf(String hdfsNameKey) {
            super(hdfsNameKey);
        }

        @Override
        public String getFsHdfsImpl() {
            return HDFS_IMPL;
        }

        @Override
        public String getSchema() {
            return SCHEMA;
        }
    }

    public static class JavaLocalFileSystem extends RawLocalFileSystem {
        private final List<FSDataInputStream> inputs = new ArrayList<>();

        @Override
        public FSDataInputStream open(Path path, int bufferSize) throws IOException {
            FSDataInputStream input = super.open(path, bufferSize);
            inputs.add(input);
            return input;
        }

        @Override
        public void close() throws IOException {
            try {
                for (FSDataInputStream input : inputs) {
                    input.close();
                }
            } finally {
                super.close();
            }
        }

        @Override
        public boolean mkdirs(Path path) throws IOException {
            Files.createDirectories(pathToFile(path).toPath());
            return true;
        }

        @Override
        public boolean mkdirs(Path path, FsPermission permission) throws IOException {
            return mkdirs(path);
        }

        @Override
        protected OutputStream createOutputStreamWithMode(
                Path path, boolean overwrite, FsPermission permission) throws IOException {
            if (overwrite) {
                return Files.newOutputStream(pathToFile(path).toPath());
            }
            return Files.newOutputStream(
                    pathToFile(path).toPath(),
                    StandardOpenOption.CREATE_NEW,
                    StandardOpenOption.WRITE);
        }
    }
}
