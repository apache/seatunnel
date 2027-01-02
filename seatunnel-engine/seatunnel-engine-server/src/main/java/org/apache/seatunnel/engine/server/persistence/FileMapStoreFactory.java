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

package org.apache.seatunnel.engine.server.persistence;

import org.apache.seatunnel.engine.server.common.statestore.EngineStateStoreNames;

import com.hazelcast.config.Config;
import com.hazelcast.config.MapConfig;
import com.hazelcast.config.MapStoreConfig;
import com.hazelcast.map.EntryLoader.MetadataAwareValue;
import com.hazelcast.map.MapLoader;
import com.hazelcast.map.MapStoreFactory;

import java.util.Properties;

public class FileMapStoreFactory implements MapStoreFactory<Object, MetadataAwareValue<Object>> {
    static final String LOAD_APPLICATION_STATE = "loadApplicationState";

    @Override
    public MapLoader<Object, MetadataAwareValue<Object>> newMapStore(
            String mapName, Properties properties) {
        properties.setProperty("businessName", mapName);
        return new FileMapStore();
    }

    /**
     * Use a mounted volume for application maps when no external MapStore has been selected. The
     * storage cluster name must remain stable across different Hazelcast clusters.
     */
    public static void configureApplicationPersistence(
            Config config, String directory, boolean restoring) {
        configureFileMap(config, EngineStateStoreNames.APPLICATION_JOB_PLANS, directory, restoring);
        configureFileMap(
                config, EngineStateStoreNames.APPLICATION_JOB_RESULTS, directory, restoring);
    }

    private static void configureFileMap(
            Config config, String mapName, String directory, boolean restoring) {
        MapConfig map = config.getMapConfig(mapName);
        MapStoreConfig persistence = map.getMapStoreConfig();
        if (persistence == null || !persistence.isEnabled()) {
            if (directory == null) {
                return;
            }
            persistence = fileStore(directory);
            map.setBackupCount(0).setMapStoreConfig(persistence);
        }
        persistence.setProperty(LOAD_APPLICATION_STATE, Boolean.toString(restoring));
    }

    private static MapStoreConfig fileStore(String directory) {
        Properties properties = new Properties();
        properties.setProperty("type", "hdfs");
        properties.setProperty("fs.defaultFS", "file:///");
        properties.setProperty("fs.file.impl", "org.apache.hadoop.fs.LocalFileSystem");
        properties.setProperty("namespace", directory);
        properties.setProperty("clusterName", "seatunnel-application");
        return new MapStoreConfig()
                .setEnabled(true)
                .setInitialLoadMode(MapStoreConfig.InitialLoadMode.EAGER)
                .setFactoryClassName(FileMapStoreFactory.class.getName())
                .setProperties(properties);
    }
}
