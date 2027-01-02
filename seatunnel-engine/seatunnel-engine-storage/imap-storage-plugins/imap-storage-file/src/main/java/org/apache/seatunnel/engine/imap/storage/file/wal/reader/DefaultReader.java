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
import org.apache.seatunnel.engine.imap.storage.file.compaction.CompactionDeferredException;
import org.apache.seatunnel.engine.imap.storage.file.compaction.ConcurrentCompactionException;
import org.apache.seatunnel.engine.imap.storage.file.compaction.HdfsCompactionStorage;
import org.apache.seatunnel.engine.serializer.api.Serializer;

import org.apache.hadoop.fs.FileStatus;
import org.apache.hadoop.fs.FileSystem;
import org.apache.hadoop.fs.Path;
import org.apache.hadoop.fs.RemoteIterator;

import java.io.BufferedInputStream;
import java.io.DataInputStream;
import java.io.EOFException;
import java.io.FileNotFoundException;
import java.io.IOException;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.Deque;
import java.util.List;
import java.util.NoSuchElementException;
import java.util.Objects;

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

        String scheme = fs.getUri().getScheme();
        // Object-store writers retain their existing streaming replay and do not use the HDFS
        // atomic-token protocol.
        boolean tokenProtocol = "hdfs".equalsIgnoreCase(scheme) || "file".equalsIgnoreCase(scheme);
        // Files are replayed while the listing is iterated, so no inventory of the namespace is
        // held. A region directory holds only files, and a recursive listing returns the files of
        // such a directory one after another, so remembering the last compaction region is enough
        // to pass over the entries its own listing has already replayed.
        Path replayedRegion = null;
        RemoteIterator<? extends FileStatus> files =
                tokenProtocol ? new PlainListing(parentPath) : fs.listFiles(parentPath, true);
        while (files.hasNext()) {
            FileStatus file = files.next();
            if (replayedRegion != null && replayedRegion.equals(file.getPath().getParent())) {
                continue;
            }
            String name = file.getPath().getName();
            if (tokenProtocol && isCompactionFile(name)) {
                replayedRegion = file.getPath().getParent();
                readCompactionRegion(replayedRegion, consumer);
            } else if (name.endsWith("wal.txt")) {
                readData(file.getPath(), file.getLen(), consumer, false, Long.MAX_VALUE);
            }
        }
    }

    /**
     * The files under a directory in the order of {@link FileSystem#listFiles(Path, boolean)}, read
     * as plain statuses.
     *
     * <p>A located listing completes each entry only when the iteration reaches it. The local file
     * system then asks the operating system about the file by name, and where that lookup fails for
     * a missing file the listing fails with it. A file of a region can be removed while replay is
     * still reading that region, long after the directory was listed, so a listing that never looks
     * a file up again is used wherever such a removal can happen.
     */
    private final class PlainListing implements RemoteIterator<FileStatus> {
        private final Deque<RemoteIterator<FileStatus>> parents = new ArrayDeque<>();
        private RemoteIterator<FileStatus> entries;
        private FileStatus next;

        private PlainListing(Path root) throws IOException {
            this.entries = fs.listStatusIterator(root);
        }

        @Override
        public boolean hasNext() throws IOException {
            while (next == null) {
                if (entries.hasNext()) {
                    FileStatus entry = entries.next();
                    if (entry.isFile()) {
                        next = entry;
                    } else {
                        parents.push(entries);
                        entries = fs.listStatusIterator(entry.getPath());
                    }
                } else if (!parents.isEmpty()) {
                    entries = parents.pop();
                } else {
                    return false;
                }
            }
            return true;
        }

        @Override
        public FileStatus next() throws IOException {
            if (!hasNext()) {
                throw new NoSuchElementException("No more files in the listing");
            }
            FileStatus file = next;
            next = null;
            return file;
        }
    }

    /** Names that only a compaction writer and its snapshots use; a legacy region has none. */
    private static boolean isCompactionFile(String name) {
        return name.equals(HdfsCompactionStorage.CURRENT_FILE)
                || name.startsWith("segment-")
                || name.startsWith(HdfsCompactionStorage.SNAPSHOT_PREFIX);
    }

    /**
     * Replays one region written with compaction and reports a commit that happened meanwhile.
     *
     * <p>The token is read before the region is listed. A commit that finished before that read had
     * already published its snapshot, so the listing shows it, and a commit that finishes later
     * changes the token. A listing taken first can miss both an input removed behind its cursor and
     * the snapshot that replaced it. The token is looked up by name because a newly initialized
     * region's token can fall behind the cursor of the listing that found the region.
     *
     * <p>Only the names and lengths of this one region's files are held, and they are sorted:
     * regional plans compact a prefix, and a snapshot must keep that prefix's replay position.
     */
    private void readCompactionRegion(Path directory, RecordConsumer<IMapFileData> consumer)
            throws IOException {
        Path tokenPath = new Path(directory, HdfsCompactionStorage.CURRENT_FILE);
        String token = readToken(tokenPath);
        List<RegionFile> files = new ArrayList<>();
        RemoteIterator<FileStatus> listing = fs.listStatusIterator(directory);
        while (listing.hasNext()) {
            FileStatus file = listing.next();
            if (file.isFile() && file.getPath().getName().endsWith("wal.txt")) {
                files.add(new RegionFile(file.getPath().getName(), file.getLen()));
            }
        }
        files.sort(Comparator.comparing(file -> file.name));
        for (RegionFile file : files) {
            try {
                readData(
                        new Path(directory, file.name),
                        file.length,
                        consumer,
                        false,
                        Long.MAX_VALUE);
            } catch (FileNotFoundException e) {
                // A commit changes the token before it removes its inputs. With the token
                // unchanged, a file that is gone was an input of a commit that finished before
                // the token was read, whose snapshot this listing shows, or it held no
                // acknowledged record: its writer removed a segment whose first write failed, or
                // a failed commit removed its own snapshot.
                requireUnchanged(tokenPath, token);
            }
        }
        requireUnchanged(tokenPath, token);
    }

    private void requireUnchanged(Path tokenPath, String token) throws IOException {
        if (!Objects.equals(token, readToken(tokenPath))) {
            throw new ConcurrentCompactionException(
                    "IMap compaction committed during replay: " + tokenPath);
        }
    }

    /**
     * Returns null for a region without a token. Its writer creates the token before the first
     * segment and every commit replaces it, so no compaction has committed there.
     */
    private String readToken(Path tokenPath) throws IOException {
        try {
            return HdfsCompactionStorage.readToken(fs, tokenPath);
        } catch (FileNotFoundException e) {
            return null;
        }
    }

    /** What replay keeps of a listed file while it reads the file's region. */
    private static final class RegionFile {
        private final String name;
        private final long length;

        private RegionFile(String name, long length) {
            this.name = name;
            this.length = length;
        }
    }

    /**
     * Completed compaction inputs must contain whole frames; a truncated sealed file is an error.
     */
    public void readCompletedFile(Path path, RecordConsumer<IMapFileData> consumer)
            throws IOException {
        readCompletedFile(path, consumer, Long.MAX_VALUE);
    }

    /** Rejects an oversized compaction input frame before allocating its serialized buffer. */
    public void readCompletedFile(
            Path path, RecordConsumer<IMapFileData> consumer, long maxRecordBytes)
            throws IOException {
        if (maxRecordBytes <= 0) {
            throw new IllegalArgumentException("Compaction record limit must be positive");
        }
        readData(path, fs.getFileStatus(path).getLen(), consumer, true, maxRecordBytes);
    }

    /** Reads the frames that lie within {@code length}, the file's size when it was listed. */
    private void readData(
            Path path,
            long length,
            RecordConsumer<IMapFileData> consumer,
            boolean requireComplete,
            long maxRecordBytes)
            throws IOException {
        long remainingBytes = length;
        byte[] metadata = new byte[WAL_DATA_METADATA_LENGTH];
        try (DataInputStream input = new DataInputStream(new BufferedInputStream(fs.open(path)))) {
            while (remainingBytes >= WAL_DATA_METADATA_LENGTH) {
                if (!readFully(input, metadata)) {
                    if (requireComplete) {
                        throw new EOFException("Incomplete sealed WAL metadata: " + path);
                    }
                    break;
                }
                remainingBytes -= WAL_DATA_METADATA_LENGTH;

                int dataLength = WALDataUtils.byteArrayToInt(metadata);
                if (dataLength < 0) {
                    throw new IOException("Negative WAL record length in " + path);
                }
                if (dataLength > remainingBytes) {
                    if (requireComplete) {
                        throw new EOFException("Incomplete sealed WAL record: " + path);
                    }
                    // The writer may have stopped in the middle of its last record.
                    break;
                }
                if (dataLength > maxRecordBytes) {
                    throw new CompactionDeferredException(
                            "Compaction deferred: serialized record exceeds compaction.max-memory-bytes="
                                    + maxRecordBytes
                                    + " in "
                                    + path);
                }

                byte[] serializedRecord = new byte[dataLength];
                if (!readFully(input, serializedRecord)) {
                    if (requireComplete) {
                        throw new EOFException("Incomplete sealed WAL record: " + path);
                    }
                    break;
                }
                remainingBytes -= dataLength;
                consumer.accept(serializer.deserialize(serializedRecord, IMapFileData.class));
            }
            if (requireComplete && remainingBytes != 0) {
                throw new EOFException("Incomplete sealed WAL tail: " + path);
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
}
