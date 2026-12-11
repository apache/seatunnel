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
package org.apache.seatunnel.engine.imap.storage.file.wal.reader;

import org.apache.seatunnel.engine.imap.storage.file.bean.IMapFileData;
import org.apache.seatunnel.engine.imap.storage.file.common.WALDataUtils;
import org.apache.seatunnel.engine.imap.storage.file.wal.writer.IFileWriter;
import org.apache.seatunnel.engine.serializer.api.Serializer;

import org.apache.hadoop.fs.FileSystem;
import org.apache.hadoop.fs.LocatedFileStatus;
import org.apache.hadoop.fs.Path;
import org.apache.hadoop.fs.RemoteIterator;

import java.io.BufferedInputStream;
import java.io.DataInputStream;
import java.io.EOFException;
import java.io.IOException;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

import static org.apache.seatunnel.engine.imap.storage.file.common.WALDataUtils.WAL_DATA_METADATA_LENGTH;

public class DefaultReader implements IFileReader<IMapFileData> {
    FileSystem fs;
    Serializer serializer;

    @Override
    public String identifier() {
        return "default";
    }

    @Override
    public void initialize(FileSystem fs, Serializer serializer) throws IOException {
        this.fs = fs;
        this.serializer = serializer;
    }

    @Override
    public List<IMapFileData> readAllData(Path parentPath) throws IOException {
        List<IMapFileData> result = new ArrayList<>();
        forEachData(parentPath, result::add);
        return result;
    }

    @Override
    public void forEachData(Path parentPath, RecordConsumer<IMapFileData> consumer)
            throws IOException {
        if (!fs.exists(parentPath)) {
            return;
        }

        for (Map.Entry<Path, List<WalFile>> writer : listFilesByWriter(parentPath).entrySet()) {
            consumer.startWriter(writer.getKey());
            for (WalFile file : writer.getValue()) {
                readData(file.status, consumer);
            }
        }
    }

    /**
     * Lists the WAL files below the path by the directory they are in, each directory in the order
     * in which its files were written.
     *
     * <p>Every writer has a directory of its own, the region of its {@code IMapFileStorage}. The
     * HDFS writer keeps one file in it. The cloud writers start a new file whenever the block size
     * is exceeded and number the files from 1 ({@code 1_wal.txt}, {@code 2_wal.txt}, ...), so a
     * writer wrote its files in the order of these numbers. A listing need not return them in that
     * order: the numbers are not padded, and {@code 10_wal.txt} sorts before {@code 2_wal.txt} by
     * name.
     */
    private Map<Path, List<WalFile>> listFilesByWriter(Path parentPath) throws IOException {
        Map<Path, List<WalFile>> filesByWriter = new LinkedHashMap<>();
        RemoteIterator<LocatedFileStatus> files = fs.listFiles(parentPath, true);
        while (files.hasNext()) {
            LocatedFileStatus file = files.next();
            if (file.getPath().getName().endsWith("wal.txt")) {
                filesByWriter
                        .computeIfAbsent(file.getPath().getParent(), directory -> new ArrayList<>())
                        .add(new WalFile(file));
            }
        }
        for (List<WalFile> writerFiles : filesByWriter.values()) {
            writerFiles.sort(WalFile.WRITE_ORDER);
        }
        return filesByWriter;
    }

    private void readData(LocatedFileStatus file, RecordConsumer<IMapFileData> consumer)
            throws IOException {
        long remainingBytes = file.getLen();
        byte[] metadata = new byte[WAL_DATA_METADATA_LENGTH];
        try (DataInputStream input =
                new DataInputStream(new BufferedInputStream(fs.open(file.getPath())))) {
            while (remainingBytes >= WAL_DATA_METADATA_LENGTH) {
                if (!readFully(input, metadata)) {
                    break;
                }
                remainingBytes -= WAL_DATA_METADATA_LENGTH;

                int dataLength = WALDataUtils.byteArrayToInt(metadata);
                if (dataLength > remainingBytes) {
                    // The writer may have stopped in the middle of its last record.
                    break;
                }

                byte[] serializedRecord = new byte[dataLength];
                if (!readFully(input, serializedRecord)) {
                    break;
                }
                remainingBytes -= dataLength;
                consumer.accept(serializer.deserialize(serializedRecord, IMapFileData.class));
            }
        }
    }

    private boolean readFully(DataInputStream input, byte[] target) throws IOException {
        try {
            input.readFully(target);
            return true;
        } catch (EOFException ignored) {
            return false;
        }
    }

    /** A WAL file and its place among the files of its writer. */
    private static final class WalFile {
        /** Ends the name of a file of the cloud writers, after the number of the file. */
        private static final String NUMBERED_NAME_SUFFIX = "_" + IFileWriter.FILE_NAME;

        private static final long NOT_NUMBERED = -1;

        /** Files without a number come first, by name, which also keeps their order stable. */
        private static final Comparator<WalFile> WRITE_ORDER =
                Comparator.comparingLong((WalFile file) -> file.number)
                        .thenComparing(file -> file.name);

        private final LocatedFileStatus status;
        private final String name;
        private final long number;

        private WalFile(LocatedFileStatus status) {
            this.status = status;
            this.name = status.getPath().getName();
            this.number = number(name);
        }

        private static long number(String name) {
            int digits = name.length() - NUMBERED_NAME_SUFFIX.length();
            // A number of up to 18 digits fits into a long.
            if (digits < 1 || digits > 18 || !name.endsWith(NUMBERED_NAME_SUFFIX)) {
                return NOT_NUMBERED;
            }
            long number = 0;
            for (int i = 0; i < digits; i++) {
                char digit = name.charAt(i);
                if (digit < '0' || digit > '9') {
                    return NOT_NUMBERED;
                }
                number = number * 10 + (digit - '0');
            }
            return number;
        }
    }
}
