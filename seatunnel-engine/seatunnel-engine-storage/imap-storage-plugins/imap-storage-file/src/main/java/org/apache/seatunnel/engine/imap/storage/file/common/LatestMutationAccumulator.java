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
 *   <li>Within one file the mutation that was appended last is kept. One writer appends to a file
 *       in the order in which the map store was called, so this is the latest write.
 *   <li>The mutations that different files kept are compared by {@link IMapFileData#compareTo}. It
 *       cannot tell in which order two writers wrote, and only keeps the outcome deterministic.
 * </ul>
 */
class LatestMutationAccumulator implements IFileReader.RecordConsumer<IMapFileData> {

    private final Map<SerializedKey, Retained> latestMutations = new HashMap<>();

    /**
     * Mutations that earlier files retained for a key, set aside when the file being read wrote the
     * key with the same timestamp. They are compared with what this file retains once it ends,
     * because only then it is known which mutation the file appended last.
     */
    private final Map<SerializedKey, IMapFileData> collisionsWithEarlierFiles = new HashMap<>();

    private final Set<SerializedKey> searchKeys;

    /** Tells the mutations of the file being read apart from those of the files read before. */
    private int currentFile;

    LatestMutationAccumulator(Set<SerializedKey> searchKeys) {
        this.searchKeys = searchKeys;
    }

    /**
     * Starts a new file. The mutations accepted until the next call are taken as appended to one
     * file in this order, which also holds for mutations accepted before the first call.
     */
    @Override
    public void startFile(Path file) {
        endCurrentFile();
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
            latestMutations.put(serializedKey, new Retained(mutation, currentFile));
            return;
        }
        long retainedTimestamp = retained.mutation.getTimestamp();
        if (mutation.getTimestamp() < retainedTimestamp) {
            return;
        }
        if (mutation.getTimestamp() == retainedTimestamp && retained.file != currentFile) {
            // Another file wrote the key with this timestamp. Its mutation is compared with the
            // one that this file appended last for the key, which is known when the file ends.
            collisionsWithEarlierFiles.put(serializedKey, retained.mutation);
        }
        // The mutation is newer, or was appended later to the same file with the same timestamp.
        retained.mutation = mutation;
        retained.file = currentFile;
    }

    int size() {
        endCurrentFile();
        return latestMutations.size();
    }

    Collection<IMapFileData> values() {
        endCurrentFile();
        return new AbstractCollection<IMapFileData>() {
            @Override
            public Iterator<IMapFileData> iterator() {
                return mutations();
            }

            @Override
            public int size() {
                return latestMutations.size();
            }
        };
    }

    Iterator<IMapFileData> iterator() {
        endCurrentFile();
        return mutations();
    }

    private Iterator<IMapFileData> mutations() {
        Iterator<Retained> retained = latestMutations.values().iterator();
        return new Iterator<IMapFileData>() {
            @Override
            public boolean hasNext() {
                return retained.hasNext();
            }

            @Override
            public IMapFileData next() {
                return retained.next().mutation;
            }

            @Override
            public void remove() {
                retained.remove();
            }
        };
    }

    /**
     * Resolves the timestamp collisions between the file read last and the files before it. Also
     * called before the result is read, so mutations accepted after that count as another file.
     */
    private void endCurrentFile() {
        for (Map.Entry<SerializedKey, IMapFileData> collision :
                collisionsWithEarlierFiles.entrySet()) {
            Retained retained = latestMutations.get(collision.getKey());
            // The file read first keeps the key when compareTo sees no difference, as before.
            if (collision.getValue().compareTo(retained.mutation) <= 0) {
                retained.mutation = collision.getValue();
            }
        }
        collisionsWithEarlierFiles.clear();
        currentFile++;
    }

    /** The mutation retained for a key, and the file it was read from. */
    private static final class Retained {
        private IMapFileData mutation;
        private int file;

        private Retained(IMapFileData mutation, int file) {
            this.mutation = mutation;
            this.file = file;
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
