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

package org.apache.seatunnel.connectors.seatunnel.iceberg.config;

import org.apache.seatunnel.api.configuration.ReadonlyConfig;
import org.apache.seatunnel.api.table.catalog.TablePath;
import org.apache.seatunnel.connectors.seatunnel.iceberg.source.enumerator.scan.IcebergStreamScanStrategy;

import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

import java.util.Collections;
import java.util.HashMap;
import java.util.Map;

/** Tests that the snapshot-locating source options reach the per-table configuration. */
public class IcebergSourceConfigTest {

    private static Map<String, Object> baseConfigs() {
        Map<String, Object> configs = new HashMap<>();
        Map<String, Object> catalogProps = new HashMap<>();
        catalogProps.put("type", "hadoop");
        catalogProps.put("warehouse", "file:///tmp/seatunnel/iceberg/hadoop/");
        configs.put(IcebergCommonOptions.KEY_CATALOG_NAME.key(), "seatunnel_test");
        configs.put(IcebergCommonOptions.CATALOG_PROPS.key(), catalogProps);
        return configs;
    }

    @Test
    public void testTablePathCarriesAllSnapshotOptions() {
        Map<String, Object> configs = baseConfigs();
        configs.put(IcebergCommonOptions.KEY_NAMESPACE.key(), "database1");
        configs.put(IcebergCommonOptions.KEY_TABLE.key(), "source");
        configs.put(IcebergSourceOptions.KEY_START_SNAPSHOT_TIMESTAMP.key(), 1000L);
        configs.put(IcebergSourceOptions.KEY_START_SNAPSHOT_ID.key(), 2000L);
        configs.put(IcebergSourceOptions.KEY_END_SNAPSHOT_ID.key(), 3000L);
        configs.put(IcebergSourceOptions.KEY_USE_SNAPSHOT_ID.key(), 4000L);
        configs.put(IcebergSourceOptions.KEY_USE_SNAPSHOT_TIMESTAMP.key(), 5000L);

        IcebergSourceConfig sourceConfig = new IcebergSourceConfig(ReadonlyConfig.fromMap(configs));

        Assertions.assertEquals(1, sourceConfig.getTableList().size());
        SourceTableConfig tableConfig =
                sourceConfig.getTableConfig(TablePath.of("database1", "source"));
        Assertions.assertEquals(1000L, tableConfig.getStartSnapshotTimestamp());
        Assertions.assertEquals(2000L, tableConfig.getStartSnapshotId());
        Assertions.assertEquals(3000L, tableConfig.getEndSnapshotId());
        Assertions.assertEquals(4000L, tableConfig.getUseSnapshotId());
        Assertions.assertEquals(5000L, tableConfig.getUseSnapshotTimestamp());
    }

    @Test
    public void testTableListCarriesPerTableSnapshotOptions() {
        Map<String, Object> configs = baseConfigs();
        configs.put(
                IcebergSourceOptions.KEY_TABLE_LIST.key(),
                Collections.singletonList(
                        new HashMap<String, Object>() {
                            {
                                put("table", "source");
                                put("startSnapshotId", 2000L);
                                put("endSnapshotId", 3000L);
                            }
                        }));
        configs.put(IcebergSourceOptions.KEY_USE_SNAPSHOT_ID.key(), 4000L);

        IcebergSourceConfig sourceConfig = new IcebergSourceConfig(ReadonlyConfig.fromMap(configs));

        Assertions.assertEquals(1, sourceConfig.getTableList().size());
        SourceTableConfig tableConfig =
                sourceConfig.getTableConfig(TablePath.of("default", "source"));
        // The per-table entry wins for its own options; the top-level option is not inherited.
        Assertions.assertEquals(2000L, tableConfig.getStartSnapshotId());
        Assertions.assertEquals(3000L, tableConfig.getEndSnapshotId());
        Assertions.assertNull(tableConfig.getUseSnapshotId());
    }

    @Test
    public void testSnapshotOptionsDefaultToNullAndLatestStrategy() {
        Map<String, Object> configs = baseConfigs();
        configs.put(IcebergCommonOptions.KEY_NAMESPACE.key(), "database1");
        configs.put(IcebergCommonOptions.KEY_TABLE.key(), "source");

        IcebergSourceConfig sourceConfig = new IcebergSourceConfig(ReadonlyConfig.fromMap(configs));

        SourceTableConfig tableConfig =
                sourceConfig.getTableConfig(TablePath.of("database1", "source"));
        Assertions.assertNull(tableConfig.getStartSnapshotTimestamp());
        Assertions.assertNull(tableConfig.getStartSnapshotId());
        Assertions.assertNull(tableConfig.getEndSnapshotId());
        Assertions.assertNull(tableConfig.getUseSnapshotId());
        Assertions.assertNull(tableConfig.getUseSnapshotTimestamp());
        Assertions.assertEquals(
                IcebergStreamScanStrategy.FROM_LATEST_SNAPSHOT,
                tableConfig.getStreamScanStrategy());
    }
}
