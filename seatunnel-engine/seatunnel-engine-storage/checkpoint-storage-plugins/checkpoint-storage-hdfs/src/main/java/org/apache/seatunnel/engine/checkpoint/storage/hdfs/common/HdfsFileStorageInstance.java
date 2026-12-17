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

package org.apache.seatunnel.engine.checkpoint.storage.hdfs.common;

import org.apache.seatunnel.shade.org.apache.commons.lang3.StringUtils;

import org.apache.seatunnel.engine.checkpoint.storage.exception.CheckpointStorageException;
import org.apache.seatunnel.engine.checkpoint.storage.hdfs.HdfsStorage;

import org.apache.hadoop.fs.FileSystem;

import java.lang.ref.WeakReference;
import java.util.HashMap;
import java.util.Locale;
import java.util.Map;

import static org.apache.hadoop.fs.CommonConfigurationKeysPublic.FS_DEFAULT_NAME_DEFAULT;
import static org.apache.hadoop.fs.FileSystem.FS_DEFAULT_NAME_KEY;
import static org.apache.seatunnel.engine.checkpoint.storage.constants.StorageConstants.STORAGE_NAME_SPACE;
import static org.apache.seatunnel.engine.checkpoint.storage.hdfs.common.AbstractConfiguration.DISABLE_CACHE_DEFAULT_VALUE;
import static org.apache.seatunnel.engine.checkpoint.storage.hdfs.common.AbstractConfiguration.DISABLE_CACHE_KEY;

public class HdfsFileStorageInstance {
    private HdfsFileStorageInstance() {
        throw new IllegalStateException("Utility class");
    }

    private static final String STORAGE_TYPE_KEY = "storage.type";
    private static final String DEFAULT_NAMESPACE = "/seatunnel/checkpoint/";
    private static final Map<Map<String, String>, StorageReference> STORAGES = new HashMap<>();

    // Preserve the first instance for callers of the original no-argument accessors.
    private static volatile HdfsStorage firstStorage;

    public static boolean isFsNull() {
        return firstStorage == null;
    }

    public static HdfsStorage getHdfsStorage() {
        return firstStorage;
    }

    /** Reuse a live storage only when the entire normalized plugin configuration matches. */
    public static synchronized HdfsStorage getOrCreateStorage(Map<String, String> config)
            throws CheckpointStorageException {
        Map<String, String> key = normalize(config);
        StorageReference reference = STORAGES.get(key);
        HdfsStorage storage = reference == null ? null : reference.get();
        // Both initStorage and setStorageNameSpace can reconfigure a previously returned instance.
        if (storage != null
                && storage.fs == reference.client.get()
                && key.get(STORAGE_NAME_SPACE).equals(storage.getStorageParentDirectory())) {
            return storage;
        }

        STORAGES.values().removeIf(entry -> entry.get() == null);
        storage = new HdfsStorage(key);
        STORAGES.put(key, new StorageReference(storage));
        if (firstStorage == null) {
            firstStorage = storage;
        }
        return storage;
    }

    private static final class StorageReference extends WeakReference<HdfsStorage> {
        private final WeakReference<FileSystem> client;

        private StorageReference(HdfsStorage storage) {
            super(storage);
            client = new WeakReference<>(storage.fs);
        }
    }

    private static Map<String, String> normalize(Map<String, String> config) {
        Map<String, String> snapshot = new HashMap<>(config);
        String type = snapshot.getOrDefault(STORAGE_TYPE_KEY, FileConfiguration.LOCAL.name());
        snapshot.put(STORAGE_TYPE_KEY, type.toUpperCase(Locale.ROOT));
        if (FileConfiguration.LOCAL.name().equalsIgnoreCase(type)) {
            snapshot.putIfAbsent(FS_DEFAULT_NAME_KEY, FS_DEFAULT_NAME_DEFAULT);
        }
        String namespace =
                StringUtils.defaultIfBlank(snapshot.get(STORAGE_NAME_SPACE), DEFAULT_NAMESPACE);
        snapshot.put(STORAGE_NAME_SPACE, StringUtils.appendIfMissing(namespace, "/"));
        String disableCache = snapshot.getOrDefault(DISABLE_CACHE_KEY, DISABLE_CACHE_DEFAULT_VALUE);
        snapshot.put(DISABLE_CACHE_KEY, Boolean.toString(Boolean.parseBoolean(disableCache)));
        return snapshot;
    }
}
