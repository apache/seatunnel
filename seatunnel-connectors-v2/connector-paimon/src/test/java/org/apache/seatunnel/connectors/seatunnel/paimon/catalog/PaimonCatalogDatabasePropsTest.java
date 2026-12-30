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

package org.apache.seatunnel.connectors.seatunnel.paimon.catalog;

import org.apache.seatunnel.shade.com.typesafe.config.ConfigFactory;

import org.apache.seatunnel.api.common.SeaTunnelAPIErrorCode;
import org.apache.seatunnel.api.configuration.ReadonlyConfig;
import org.apache.seatunnel.api.configuration.util.ConfigValidator;
import org.apache.seatunnel.api.configuration.util.OptionValidationException;
import org.apache.seatunnel.api.table.catalog.TablePath;
import org.apache.seatunnel.common.exception.SeaTunnelRuntimeException;
import org.apache.seatunnel.connectors.seatunnel.paimon.config.PaimonSinkConfig;
import org.apache.seatunnel.connectors.seatunnel.paimon.sink.PaimonSinkFactory;

import org.apache.paimon.catalog.Catalog;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.lang.reflect.Field;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Collections;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertDoesNotThrow;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.verifyNoMoreInteractions;

public class PaimonCatalogDatabasePropsTest {

    private static final String CATALOG_NAME = "paimon_catalog";

    @Test
    public void createDatabasePassesThroughArbitraryDatabasePropsOnHiveCatalog() throws Exception {
        Map<String, String> dbProps = new LinkedHashMap<>();
        dbProps.put(Catalog.COMMENT_PROP, "Orders database");
        dbProps.put(Catalog.DB_LOCATION_PROP, "hdfs://nameservice1/warehouse/orders.db");
        dbProps.put("table-default.file.format", "parquet");
        dbProps.put("custom.team", "data-platform");

        Map<String, Object> properties = hiveBaseProps();
        properties.put("paimon.database.props", dbProps);

        PaimonCatalog catalog = new PaimonCatalog(CATALOG_NAME, ReadonlyConfig.fromMap(properties));
        Catalog delegate = mock(Catalog.class);
        injectDelegateCatalog(catalog, delegate);

        catalog.createDatabase(TablePath.of("orders_db", "orders"), true);

        verify(delegate).createDatabase("orders_db", true, dbProps);
        verifyNoMoreInteractions(delegate);
    }

    @Test
    public void createDatabaseOnHiveCatalogDoesNotInjectHadoopUserNameWhenOwnerAbsent()
            throws Exception {
        Map<String, String> dbProps = new LinkedHashMap<>();
        dbProps.put(Catalog.COMMENT_PROP, "Orders database");
        dbProps.put("custom.key", "custom_value");

        Map<String, Object> properties = hiveBaseProps();
        properties.put("paimon.database.props", dbProps);
        properties.put(
                "paimon.hadoop.conf", Collections.singletonMap("hadoop_user_name", " alice "));

        PaimonCatalog catalog = new PaimonCatalog(CATALOG_NAME, ReadonlyConfig.fromMap(properties));
        Catalog delegate = mock(Catalog.class);
        injectDelegateCatalog(catalog, delegate);

        catalog.createDatabase(TablePath.of("orders_db", "orders"), true);

        verify(delegate).createDatabase("orders_db", true, dbProps);
        verifyNoMoreInteractions(delegate);
    }

    @Test
    public void createDatabaseOnHiveCatalogPreservesTwoArgOverloadWhenPropsOmitted(
            @TempDir Path tempDir) throws Exception {
        String coreSiteXml =
                "<configuration><property><name>hadoop_user_name</name><value>bob</value></property></configuration>";
        Files.write(tempDir.resolve("core-site.xml"), coreSiteXml.getBytes(StandardCharsets.UTF_8));

        Map<String, Object> confPathProps = hiveBaseProps();
        confPathProps.put("paimon.hadoop.conf-path", tempDir.toString());

        PaimonCatalog confPathCatalog =
                new PaimonCatalog(CATALOG_NAME, ReadonlyConfig.fromMap(confPathProps));
        Catalog confPathDelegate = mock(Catalog.class);
        injectDelegateCatalog(confPathCatalog, confPathDelegate);

        confPathCatalog.createDatabase(TablePath.of("orders_db", "orders"), false);

        verify(confPathDelegate).createDatabase("orders_db", false);
        verifyNoMoreInteractions(confPathDelegate);

        Map<String, Object> inlineHadoopUserProps = hiveBaseProps();
        inlineHadoopUserProps.put(
                "paimon.hadoop.conf", Collections.singletonMap("hadoop_user_name", "alice"));

        PaimonCatalog inlineCatalog =
                new PaimonCatalog(CATALOG_NAME, ReadonlyConfig.fromMap(inlineHadoopUserProps));
        Catalog inlineDelegate = mock(Catalog.class);
        injectDelegateCatalog(inlineCatalog, inlineDelegate);

        inlineCatalog.createDatabase(TablePath.of("orders_db", "orders"), true);

        verify(inlineDelegate).createDatabase("orders_db", true);
        verifyNoMoreInteractions(inlineDelegate);
    }

    @Test
    public void explicitOwnerInDatabasePropsIsPassedThroughOnHiveCatalog() throws Exception {
        Map<String, String> dbProps = new LinkedHashMap<>();
        dbProps.put(Catalog.OWNER_PROP, "explicit_owner");
        dbProps.put(Catalog.COMMENT_PROP, "db comment");

        Map<String, Object> properties = hiveBaseProps();
        properties.put("paimon.database.props", dbProps);
        properties.put("paimon.hadoop.conf", Collections.singletonMap("hadoop_user_name", "alice"));

        PaimonCatalog catalog = new PaimonCatalog(CATALOG_NAME, ReadonlyConfig.fromMap(properties));
        Catalog delegate = mock(Catalog.class);
        injectDelegateCatalog(catalog, delegate);

        catalog.createDatabase(TablePath.of("orders_db", "orders"), true);

        verify(delegate).createDatabase("orders_db", true, dbProps);
        verifyNoMoreInteractions(delegate);
    }

    @Test
    public void createDatabaseOnRestCatalogPassesThroughDatabasePropsWithoutHadoopUserName()
            throws Exception {
        Map<String, String> dbProps = new LinkedHashMap<>();
        dbProps.put(Catalog.COMMENT_PROP, "REST database");
        dbProps.put("custom.env", "prod");

        Map<String, Object> properties = new HashMap<>();
        properties.put("warehouse", "managed-warehouse");
        properties.put("catalog_type", "rest");
        properties.put("catalog_uri", "https://catalog.example.com");
        properties.put("token.provider", "bear");
        properties.put("token", "test-token");
        properties.put("database", "rest_db");
        properties.put("table", "rest_tbl");
        properties.put("paimon.hadoop.conf", Collections.singletonMap("hadoop_user_name", "alice"));
        properties.put("paimon.database.props", dbProps);

        PaimonCatalog catalog = new PaimonCatalog(CATALOG_NAME, ReadonlyConfig.fromMap(properties));
        Catalog delegate = mock(Catalog.class);
        injectDelegateCatalog(catalog, delegate);

        catalog.createDatabase(TablePath.of("rest_db", "rest_tbl"), true);

        verify(delegate).createDatabase("rest_db", true, dbProps);
        verifyNoMoreInteractions(delegate);
    }

    @Test
    public void createDatabaseOnFilesystemCatalogSkipsHadoopOwnerButPassesExplicitDatabaseProps()
            throws Exception {
        Map<String, Object> noDbProps = new HashMap<>();
        noDbProps.put("warehouse", "/tmp/paimon");
        noDbProps.put("catalog_type", "filesystem");
        noDbProps.put("database", "fs_db");
        noDbProps.put("table", "fs_tbl");
        noDbProps.put("paimon.hadoop.conf", Collections.singletonMap("hadoop_user_name", "alice"));

        PaimonCatalog catalogWithoutProps =
                new PaimonCatalog(CATALOG_NAME, ReadonlyConfig.fromMap(noDbProps));
        Catalog delegateWithoutProps = mock(Catalog.class);
        injectDelegateCatalog(catalogWithoutProps, delegateWithoutProps);

        catalogWithoutProps.createDatabase(TablePath.of("fs_db", "fs_tbl"), true);
        verify(delegateWithoutProps).createDatabase("fs_db", true);
        verifyNoMoreInteractions(delegateWithoutProps);

        Map<String, String> explicitProps = Collections.singletonMap("custom.k", "v");
        Map<String, Object> withDbProps = new HashMap<>(noDbProps);
        withDbProps.put("paimon.database.props", explicitProps);

        PaimonCatalog catalogWithProps =
                new PaimonCatalog(CATALOG_NAME, ReadonlyConfig.fromMap(withDbProps));
        Catalog delegateWithProps = mock(Catalog.class);
        injectDelegateCatalog(catalogWithProps, delegateWithProps);

        catalogWithProps.createDatabase(TablePath.of("fs_db", "fs_tbl"), true);
        verify(delegateWithProps).createDatabase("fs_db", true, explicitProps);
        verifyNoMoreInteractions(delegateWithProps);
    }

    @Test
    public void createDatabaseOnHiveCatalogWithoutOwnerOrPropsUsesTwoArgOverload()
            throws Exception {
        // Unset hadoop_user_name and unset paimon.database.props.
        PaimonCatalog unsetCatalog =
                new PaimonCatalog(CATALOG_NAME, ReadonlyConfig.fromMap(hiveBaseProps()));
        Catalog unsetDelegate = mock(Catalog.class);
        injectDelegateCatalog(unsetCatalog, unsetDelegate);

        unsetCatalog.createDatabase(TablePath.of("orders_db", "orders"), true);
        verify(unsetDelegate).createDatabase("orders_db", true);
        verifyNoMoreInteractions(unsetDelegate);

        // Blank hadoop_user_name and unset paimon.database.props.
        Map<String, Object> blankOwnerProps = hiveBaseProps();
        blankOwnerProps.put(
                "paimon.hadoop.conf", Collections.singletonMap("hadoop_user_name", "   "));
        PaimonCatalog blankCatalog =
                new PaimonCatalog(CATALOG_NAME, ReadonlyConfig.fromMap(blankOwnerProps));
        Catalog blankDelegate = mock(Catalog.class);
        injectDelegateCatalog(blankCatalog, blankDelegate);

        blankCatalog.createDatabase(TablePath.of("orders_db", "orders"), true);
        verify(blankDelegate).createDatabase("orders_db", true);
        verifyNoMoreInteractions(blankDelegate);
    }

    @Test
    public void rejectInvalidDatabasePropsAcrossConfigCatalogAndOptionRules() {
        assertInvalidDatabaseProps(Collections.singletonMap("   ", "val"), "blank property key");
        assertInvalidDatabaseProps(
                Collections.singletonMap(" owner ", "bob"), "leading or trailing whitespace");

        Map<String, String> nullValProps = new HashMap<>();
        nullValProps.put(Catalog.COMMENT_PROP, null);
        assertInvalidDatabaseProps(nullValProps, "null value");

        assertInvalidDatabaseProps(
                Collections.singletonMap(Catalog.OWNER_PROP, "   "), "must not be blank");
    }

    @Test
    public void createDatabaseParsesQuotedDottedKeysFromHocon() throws Exception {
        String hocon =
                "catalog_type = \"hive\"\n"
                        + "catalog_uri = \"thrift://localhost:9083\"\n"
                        + "warehouse = \"/tmp/paimon\"\n"
                        + "database = \"orders_db\"\n"
                        + "table = \"orders\"\n"
                        + "paimon.database.props = {\n"
                        + "  owner = \"data_owner\"\n"
                        + "  comment = \"Orders database\"\n"
                        + "  \"table-default.file.format\" = \"parquet\"\n"
                        + "}\n";
        ReadonlyConfig config = ReadonlyConfig.fromConfig(ConfigFactory.parseString(hocon));
        assertDoesNotThrow(
                () -> ConfigValidator.of(config).validate(new PaimonSinkFactory().optionRule()));
        assertDoesNotThrow(
                () -> ConfigValidator.of(config).validate(new PaimonCatalogFactory().optionRule()));

        PaimonCatalog catalog = new PaimonCatalog(CATALOG_NAME, config);
        Catalog delegate = mock(Catalog.class);
        injectDelegateCatalog(catalog, delegate);

        catalog.createDatabase(TablePath.of("orders_db", "orders"), true);

        Map<String, String> expected = new LinkedHashMap<>();
        expected.put(Catalog.OWNER_PROP, "data_owner");
        expected.put(Catalog.COMMENT_PROP, "Orders database");
        expected.put("table-default.file.format", "parquet");
        verify(delegate).createDatabase("orders_db", true, expected);
        verifyNoMoreInteractions(delegate);
    }

    @Test
    public void realFileSystemCatalogHandlesEmptyAndLocationDatabaseProps(@TempDir Path tempDir) {
        Map<String, Object> baseProps = new HashMap<>();
        baseProps.put("warehouse", tempDir.toUri().toString());
        baseProps.put("catalog_type", "filesystem");
        baseProps.put("database", "fs_db");
        baseProps.put("table", "fs_tbl");
        baseProps.put("paimon.hadoop.conf", Collections.singletonMap("hadoop_user_name", "alice"));

        try (PaimonCatalog catalog =
                new PaimonCatalog(CATALOG_NAME, ReadonlyConfig.fromMap(baseProps))) {
            catalog.open();
            catalog.createDatabase(TablePath.of("fs_db", "fs_tbl"), true);
            assertTrue(catalog.databaseExists("fs_db"));
        }

        Map<String, Object> withLocation = new HashMap<>(baseProps);
        withLocation.put(
                "paimon.database.props",
                Collections.singletonMap(
                        Catalog.DB_LOCATION_PROP, tempDir.resolve("custom").toUri().toString()));
        try (PaimonCatalog catalog =
                new PaimonCatalog(CATALOG_NAME, ReadonlyConfig.fromMap(withLocation))) {
            catalog.open();
            assertThrows(
                    IllegalArgumentException.class,
                    () -> catalog.createDatabase(TablePath.of("fs_db_loc", "fs_tbl"), true));
        }
    }

    private static void assertInvalidDatabaseProps(
            Map<String, String> invalidProps, String expectedMessagePart) {
        Map<String, Object> configMap = hiveBaseProps();
        configMap.put("paimon.database.props", invalidProps);
        ReadonlyConfig config = ReadonlyConfig.fromMap(configMap);

        SeaTunnelRuntimeException sinkEx =
                assertThrows(SeaTunnelRuntimeException.class, () -> new PaimonSinkConfig(config));
        assertEquals(
                SeaTunnelAPIErrorCode.CONFIG_VALIDATION_FAILED, sinkEx.getSeaTunnelErrorCode());
        assertTrue(sinkEx.getMessage().contains(expectedMessagePart));

        SeaTunnelRuntimeException catalogEx =
                assertThrows(
                        SeaTunnelRuntimeException.class,
                        () -> new PaimonCatalog(CATALOG_NAME, config));
        assertEquals(
                SeaTunnelAPIErrorCode.CONFIG_VALIDATION_FAILED, catalogEx.getSeaTunnelErrorCode());
        assertTrue(catalogEx.getMessage().contains(expectedMessagePart));

        OptionValidationException sinkRuleEx =
                assertThrows(
                        OptionValidationException.class,
                        () ->
                                ConfigValidator.of(config)
                                        .validate(new PaimonSinkFactory().optionRule()));
        assertTrue(sinkRuleEx.getMessage().contains(expectedMessagePart));

        OptionValidationException catalogRuleEx =
                assertThrows(
                        OptionValidationException.class,
                        () ->
                                ConfigValidator.of(config)
                                        .validate(new PaimonCatalogFactory().optionRule()));
        assertTrue(catalogRuleEx.getMessage().contains(expectedMessagePart));
    }

    private static Map<String, Object> hiveBaseProps() {
        Map<String, Object> properties = new HashMap<>();
        properties.put("warehouse", "/tmp/paimon");
        properties.put("catalog_type", "hive");
        properties.put("catalog_uri", "thrift://localhost:9083");
        properties.put("database", "orders_db");
        properties.put("table", "orders");
        return properties;
    }

    private static void injectDelegateCatalog(PaimonCatalog paimonCatalog, Catalog delegate)
            throws Exception {
        Field catalogField = PaimonCatalog.class.getDeclaredField("catalog");
        catalogField.setAccessible(true);
        catalogField.set(paimonCatalog, delegate);
    }
}
