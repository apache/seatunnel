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

package org.apache.seatunnel.engine.imap.storage.file.common;

import org.apache.seatunnel.engine.imap.storage.file.bean.IMapFileData;
import org.apache.seatunnel.engine.imap.storage.file.wal.reader.IFileReader;

import org.apache.hadoop.fs.Path;

import java.util.AbstractCollection;
import java.util.Arrays;
import java.util.Collection;
import java.util.HashMap;
import java.util.Iterator;
import java.util.Map;
import java.util.Objects;
import java.util.Set;

/**
 * Retains only the latest WAL mutation for each serialized key.
 *
 * <p>The latest mutation of a key is the one with the highest timestamp. Timestamps have
 * millisecond precision, and consecutive writes of one key often share one. Such a collision is
 * resolved in two steps:
 *
 * <ul>
 *   <li>Of the mutations of one writer the one that it wrote last is kept. A writer writes in the
 *       order in which the map store was called, so this is the latest write. Within a file it is
 *       the mutation read last, and between two files of the writer it is the one in the file that
 *       the writer wrote later. The reader tells which file the mutations are read from, so this
 *       does not depend on the order in which the files are read.
 *   <li>The mutations that different writers kept are compared by {@link IMapFileData#compareTo}.
 *       It cannot tell in which order two writers wrote, and only keeps the outcome deterministic.
 * </ul>
 */
class LatestMutationAccumulator implements IFileReader.RecordConsumer<IMapFileData> {

    private final Map<SerializedKey, Retained> latestMutations = new HashMap<>();

    private final Set<SerializedKey> searchKeys;

    /**
     * The writer of the file being read. Mutations accepted before a file is announced count as one
     * file of one writer.
     */
    private String currentWriter = "";

    private long currentSequence;

    LatestMutationAccumulator(Set<SerializedKey> searchKeys) {
        this.searchKeys = searchKeys;
    }

    @Override
    public void startFile(Path writer, long sequence) {
        String announced = writer.toString();
        // Nothing but this string and the sequence is retained of a file, and the files of a writer
        // that are read one after the other share the string.
        if (!announced.equals(currentWriter)) {
            currentWriter = announced;
        }
        currentSequence = sequence;
    }

    @Override
    public void accept(IMapFileData mutation) {
        SerializedKey serializedKey =
                SerializedKey.of(mutation.getKey(), mutation.getKeyClassName());
        if (searchKeys != null && !searchKeys.contains(serializedKey)) {
            return;
        }

        Retained retained = latestMutations.get(serializedKey);
        if (retained == null) {
            latestMutations.put(
                    serializedKey, new Retained(mutation, currentWriter, currentSequence));
            return;
        }
        long retainedTimestamp = retained.mutation.getTimestamp();
        if (mutation.getTimestamp() < retainedTimestamp) {
            return;
        }
        if (mutation.getTimestamp() > retainedTimestamp) {
            retained.mutation = mutation;
            retained.writer = currentWriter;
            retained.sequence = currentSequence;
            retained.otherWriter = null;
            return;
        }

        // The timestamps are equal. What the writer of this file retained so far is replaced unless
        // it is in a file that the writer wrote later.
        Retained ofWriter = retained;
        Retained last = retained;
        while (ofWriter != null && !ofWriter.writer.equals(currentWriter)) {
            last = ofWriter;
            ofWriter = ofWriter.otherWriter;
        }
        if (ofWriter == null) {
            // Another writer wrote the key with this timestamp. Its mutation is compared with those
            // of the other writers when the result is read, because only then it is known which
            // mutation each writer wrote last.
            last.otherWriter = new Retained(mutation, currentWriter, currentSequence);
        } else if (currentSequence >= ofWriter.sequence) {
            ofWriter.mutation = mutation;
            ofWriter.sequence = currentSequence;
        }
    }

    int size() {
        return latestMutations.size();
    }

    Collection<IMapFileData> values() {
        return new AbstractCollection<IMapFileData>() {
            @Override
            public Iterator<IMapFileData> iterator() {
                return LatestMutationAccumulator.this.iterator();
            }

            @Override
            public int size() {
                return latestMutations.size();
            }
        };
    }

    Iterator<IMapFileData> iterator() {
        Iterator<Retained> retained = latestMutations.values().iterator();
        return new Iterator<IMapFileData>() {
            @Override
            public boolean hasNext() {
                return retained.hasNext();
            }

            @Override
            public IMapFileData next() {
                return retained.next().latest();
            }

            @Override
            public void remove() {
                retained.remove();
            }
        };
    }

    /**
     * The mutation that a writer retains for a key, and the place of its file among the files of
     * that writer. Other writers that wrote the key with the same timestamp follow, in the order in
     * which they were first read.
     */
    private static final class Retained {
        private IMapFileData mutation;
        private String writer;
        private long sequence;
        private Retained otherWriter;

        private Retained(IMapFileData mutation, String writer, long sequence) {
            this.mutation = mutation;
            this.writer = writer;
            this.sequence = sequence;
        }

        /** Resolves a timestamp collision between writers. */
        private IMapFileData latest() {
            IMapFileData latest = mutation;
            for (Retained other = otherWriter; other != null; other = other.otherWriter) {
                // The writer read first keeps the key when compareTo sees no difference, as before.
                if (other.mutation.compareTo(latest) < 0) {
                    latest = other.mutation;
                }
            }
            return latest;
        }
    }

    static final class SerializedKey {
        private final byte[] key;
        private final String className;
        private final int hashCode;

        private SerializedKey(byte[] key, String className) {
            this.key = key;
            this.className = className;
            this.hashCode = 31 * Arrays.hashCode(key) + Objects.hashCode(className);
        }

        static SerializedKey of(byte[] key, String className) {
            return new SerializedKey(key, className);
        }

        @Override
        public boolean equals(Object object) {
            if (this == object) {
                return true;
            }
            if (!(object instanceof SerializedKey)) {
                return false;
            }
            SerializedKey that = (SerializedKey) object;
            return Arrays.equals(key, that.key) && Objects.equals(className, that.className);
        }

        @Override
        public int hashCode() {
            return hashCode;
        }
    }
}
