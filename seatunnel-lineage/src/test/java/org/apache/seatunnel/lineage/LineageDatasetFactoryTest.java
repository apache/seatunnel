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

package org.apache.seatunnel.lineage;

import org.apache.seatunnel.lineage.extractor.DorisLineageDatasetExtractor;
import org.apache.seatunnel.lineage.extractor.JdbcLineageDatasetExtractor;
import org.apache.seatunnel.lineage.extractor.PaimonLineageDatasetExtractor;

import org.apache.logging.log4j.Level;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.core.LogEvent;
import org.apache.logging.log4j.core.Logger;
import org.apache.logging.log4j.core.appender.AbstractAppender;
import org.apache.logging.log4j.core.layout.PatternLayout;

import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.ServiceLoader;
import java.util.stream.Collectors;
import java.util.stream.StreamSupport;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

class LineageDatasetFactoryTest {

    /**
     * A SeaTunnel job normally declares a connector as a named block, for example {@code sink {
     * Paimon { ... } }}. The option map for that block carries no {@code plugin_name} entry, so the
     * caller must pass the plugin name; otherwise the most common job syntax silently produces no
     * lineage at all.
     */
    @Test
    void usesTheSuppliedPluginNameWhenOptionsDoNotCarryOne() {
        Map<String, Object> options = paimonOptions();

        assertTrue(
                LineageDatasetFactory.fromConnectorOptions(options).isEmpty(),
                "options from a named block cannot identify the connector on their own");

        List<LineageDataset> datasets =
                LineageDatasetFactory.fromConnectorOptions("Paimon", options);

        assertEquals(1, datasets.size());
        assertEquals("paimon://paimon_s3/seatunnel_lineage_verify", datasets.get(0).namespace());
        assertEquals("st_verify_paimon", datasets.get(0).name());
    }

    @Test
    void stillReadsThePluginNameFromOptionsWhenPresent() {
        Map<String, Object> options = paimonOptions();
        options.put("plugin_name", "Paimon");

        List<LineageDataset> datasets = LineageDatasetFactory.fromConnectorOptions(options);

        assertEquals(1, datasets.size());
        assertEquals("paimon://paimon_s3/seatunnel_lineage_verify", datasets.get(0).namespace());
    }

    /**
     * Paimon's catalog is part of the dataset identity, so an absent catalog must not be guessed.
     */
    @Test
    void emitsNothingForPaimonWithoutAnExplicitCatalog() {
        Map<String, Object> options = paimonOptions();
        options.remove("catalog_name");

        assertTrue(LineageDatasetFactory.fromConnectorOptions("Paimon", options).isEmpty());
    }

    /**
     * Doris advertises its Stream Load HTTP port in {@code fenodes}, but the lineage namespace must
     * use the MySQL query port, otherwise the table splits into two nodes in the graph.
     */
    @Test
    void usesTheDorisQueryPortRatherThanTheFenodesPort() {
        Map<String, Object> options = new LinkedHashMap<>();
        options.put("fenodes", "fe.example:8030");
        options.put("database", "ds71");
        options.put("table", "orders");

        List<LineageDataset> datasets =
                LineageDatasetFactory.fromConnectorOptions("Doris", options);

        assertEquals(1, datasets.size());
        assertEquals("mysql://fe.example:9030", datasets.get(0).namespace());
        assertEquals("ds71.orders", datasets.get(0).name());
    }

    @Test
    void extractsJdbcIdentityFromUrlAndTableOptions() {
        Map<String, Object> options = new LinkedHashMap<>();
        options.put("url", "jdbc:postgresql://db.example.com:5432/warehouse");
        options.put("database", "sales");
        options.put("table", "orders");

        List<LineageDataset> datasets = LineageDatasetFactory.fromConnectorOptions("Jdbc", options);

        assertEquals(1, datasets.size());
        assertEquals("postgresql://db.example.com:5432", datasets.get(0).namespace());
        assertEquals("sales.orders", datasets.get(0).name());
    }

    /**
     * MySQL-CDC names its tables through {@code table-names} as fully qualified {@code db.table}
     * entries and keeps the {@code mysql://} scheme, so it merges with JDBC reads of the same
     * table.
     */
    @Test
    void readsMySqlCdcTableNamesWithUrl() {
        Map<String, Object> options = new LinkedHashMap<>();
        options.put("url", "jdbc:mysql://192.168.10.131:3306");
        options.put("table-names", Arrays.asList("ds71.orders"));

        List<LineageDataset> datasets =
                LineageDatasetFactory.fromConnectorOptions("MySQL-CDC", options);

        assertEquals(1, datasets.size());
        assertEquals("mysql://192.168.10.131:3306", datasets.get(0).namespace());
        assertEquals("ds71.orders", datasets.get(0).name());
    }

    /** {@code base-url} is the fallback key of the CDC {@code url} option. */
    @Test
    void readsMySqlCdcTableNamesWithBaseUrl() {
        Map<String, Object> options = new LinkedHashMap<>();
        options.put("base-url", "jdbc:mysql://192.168.10.131:3306/ds71");
        options.put("table-names", Arrays.asList("ds71.orders"));

        List<LineageDataset> datasets =
                LineageDatasetFactory.fromConnectorOptions("MySQL-CDC", options);

        assertEquals(1, datasets.size());
        assertEquals("mysql://192.168.10.131:3306", datasets.get(0).namespace());
        assertEquals("ds71.orders", datasets.get(0).name());
    }

    /**
     * Every {@code table-names} entry becomes its own dataset; {@code database-names} only filters
     * the binlog subscription and must not requalify the listed tables.
     */
    @Test
    void expandsEveryMySqlCdcTableName() {
        Map<String, Object> options = new LinkedHashMap<>();
        options.put("base-url", "jdbc:mysql://192.168.10.131:3306");
        options.put("database-names", Arrays.asList("ds71"));
        options.put("table-names", Arrays.asList("ds71.orders", "ds72.customers"));

        List<LineageDataset> datasets =
                LineageDatasetFactory.fromConnectorOptions("MySQL-CDC", options);

        assertEquals(2, datasets.size());
        assertEquals("mysql://192.168.10.131:3306", datasets.get(0).namespace());
        assertEquals("ds71.orders", datasets.get(0).name());
        assertEquals("mysql://192.168.10.131:3306", datasets.get(1).namespace());
        assertEquals("ds72.customers", datasets.get(1).name());
    }

    @Test
    void stillReadsJdbcTablePathAndTableList() {
        Map<String, Object> single = new LinkedHashMap<>();
        single.put("url", "jdbc:mysql://192.168.10.131:3306/ds71");
        single.put("table_path", "ds71.orders");

        List<LineageDataset> datasets = LineageDatasetFactory.fromConnectorOptions("Jdbc", single);

        assertEquals(1, datasets.size());
        assertEquals("mysql://192.168.10.131:3306", datasets.get(0).namespace());
        assertEquals("ds71.orders", datasets.get(0).name());

        Map<String, Object> entry = new LinkedHashMap<>();
        entry.put("table", "customers");
        Map<String, Object> multi = new LinkedHashMap<>();
        multi.put("url", "jdbc:mysql://192.168.10.131:3306/ds72");
        multi.put("table_list", Arrays.asList(entry));
        multi.put("table-names", Arrays.asList("ignored.other"));

        datasets = LineageDatasetFactory.fromConnectorOptions("Jdbc", multi);

        assertEquals(1, datasets.size());
        assertEquals("mysql://192.168.10.131:3306", datasets.get(0).namespace());
        assertEquals("ds72.customers", datasets.get(0).name());
    }

    @Test
    void preservesThreePartCdcTableNames() {
        Map<String, Object> options = new LinkedHashMap<>();
        options.put("base-url", "jdbc:sqlserver://db.example.com:1433");
        options.put("table-names", Arrays.asList("seatunnel.dbo.orders"));

        List<LineageDataset> datasets =
                LineageDatasetFactory.fromConnectorOptions("SqlServer-CDC", options);

        assertEquals(1, datasets.size());
        assertEquals("sqlserver://db.example.com:1433", datasets.get(0).namespace());
        assertEquals("seatunnel.dbo.orders", datasets.get(0).name());
    }

    @Test
    void emitsNothingForAnUnsupportedConnector() {
        Map<String, Object> options = new LinkedHashMap<>();
        options.put("row.num", 10);

        assertTrue(LineageDatasetFactory.fromConnectorOptions("FakeSource", options).isEmpty());
    }

    /**
     * Doris options may also carry a {@code url}-like key. The named Doris extractor (order 20)
     * must still win over the JDBC heuristic (order 100), otherwise Doris tables would be named as
     * JDBC datasets.
     */
    @Test
    void prefersDorisOverJdbcWhenOptionsAlsoCarryAUrl() {
        Map<String, Object> options = new LinkedHashMap<>();
        options.put("fenodes", "fe.example:8030");
        options.put("database", "ds71");
        options.put("table", "orders");
        // Distinct from the Doris naming path so a JDBC-first order would fail this assertion.
        options.put("url", "jdbc:postgresql://other-host:5432/other_db");

        List<LineageDataset> datasets =
                LineageDatasetFactory.fromConnectorOptions("Doris", options);

        assertEquals(1, datasets.size());
        assertEquals("mysql://fe.example:9030", datasets.get(0).namespace());
        assertEquals("ds71.orders", datasets.get(0).name());
    }

    @Test
    void builtInExtractorOrdersKeepNamedConnectorsBeforeJdbc() {
        Map<Class<?>, Integer> orders =
                StreamSupport.stream(
                                ServiceLoader.load(LineageDatasetExtractor.class).spliterator(),
                                false)
                        .collect(
                                Collectors.toMap(
                                        extractor -> extractor.getClass(),
                                        LineageDatasetExtractor::order));

        // Named connectors (10, 20) must stay ahead of the JDBC heuristic (100).
        assertEquals(10, orders.get(PaimonLineageDatasetExtractor.class));
        assertEquals(20, orders.get(DorisLineageDatasetExtractor.class));
        assertEquals(100, orders.get(JdbcLineageDatasetExtractor.class));
    }

    @Test
    void discoversBuiltInExtractorsThroughServiceLoader() {
        List<String> names =
                StreamSupport.stream(
                                ServiceLoader.load(LineageDatasetExtractor.class).spliterator(),
                                false)
                        .map(extractor -> extractor.getClass().getSimpleName())
                        .sorted()
                        .collect(Collectors.toList());

        assertEquals(
                List.of(
                        "DorisLineageDatasetExtractor",
                        "JdbcLineageDatasetExtractor",
                        "PaimonLineageDatasetExtractor"),
                names);
    }

    @Test
    void returnsNoDatasetsWhenAnExtractorThrows() {
        Map<String, Object> options = new LinkedHashMap<>();
        options.put("password", "secret-value");
        options.put("url", "jdbc:mysql://db.example.com/sales");
        LineageDatasetExtractor throwing =
                new LineageDatasetExtractor() {
                    @Override
                    public boolean supports(String pluginName, Map<String, ?> connectorOptions) {
                        if ("ThrowingSupports".equals(pluginName)) {
                            throw new IllegalStateException("supports failed");
                        }
                        return "ThrowingExtract".equals(pluginName);
                    }

                    @Override
                    public List<LineageDataset> extract(Map<String, ?> connectorOptions) {
                        throw new IllegalStateException("extract failed");
                    }
                };
        Logger logger = (Logger) LogManager.getLogger(LineageDatasetFactory.class);
        CapturingAppender appender = new CapturingAppender();
        Level originalLevel = logger.getLevel();
        boolean originalAdditive = logger.isAdditive();
        logger.addAppender(appender);
        logger.setLevel(Level.WARN);
        logger.setAdditive(false);
        appender.start();
        try {
            assertTrue(
                    LineageDatasetFactory.fromExtractors(
                                    "ThrowingSupports",
                                    options,
                                    Collections.singletonList(throwing))
                            .isEmpty());
            assertTrue(
                    LineageDatasetFactory.fromExtractors(
                                    "ThrowingExtract", options, Collections.singletonList(throwing))
                            .isEmpty());
        } finally {
            logger.removeAppender(appender);
            logger.setLevel(originalLevel);
            logger.setAdditive(originalAdditive);
            appender.stop();
        }

        assertEquals(2, appender.events.size());
        for (LogEvent record : appender.events) {
            String message = record.getMessage().getFormattedMessage();
            assertEquals(Level.WARN, record.getLevel());
            assertTrue(message.contains(throwing.getClass().getName()), message);
            assertFalse(message.contains("secret-value"), message);
            assertFalse(message.contains("jdbc:mysql"), message);
        }
        assertTrue(
                appender.events
                        .get(0)
                        .getMessage()
                        .getFormattedMessage()
                        .contains("ThrowingSupports"));
        assertTrue(
                appender.events
                        .get(1)
                        .getMessage()
                        .getFormattedMessage()
                        .contains("ThrowingExtract"));
    }

    @Test
    void returnsNoDatasetsWhenDorisFenodesIsOnlyAComma() {
        Map<String, Object> options = new LinkedHashMap<>();
        options.put("fenodes", ",");
        options.put("database", "d");
        options.put("table", "t");

        assertTrue(LineageDatasetFactory.fromConnectorOptions("Doris", options).isEmpty());
    }

    @Test
    void skipsAnExtractorWhoseOrderFails() {
        LineageDatasetExtractor broken =
                new LineageDatasetExtractor() {
                    @Override
                    public int order() {
                        throw new IllegalStateException("bad order");
                    }

                    @Override
                    public boolean supports(String pluginName, Map<String, ?> options) {
                        return false;
                    }

                    @Override
                    public List<LineageDataset> extract(Map<String, ?> options) {
                        return Collections.emptyList();
                    }
                };

        List<LineageDatasetExtractor> ordered =
                LineageDatasetFactory.orderExtractors(
                        Arrays.asList(broken, new JdbcLineageDatasetExtractor()));

        assertEquals(1, ordered.size());
        assertEquals(JdbcLineageDatasetExtractor.class, ordered.get(0).getClass());
    }

    @Test
    void extractsOracleThinSidAndServiceUrls() {
        Map<String, Object> sid = new LinkedHashMap<>();
        sid.put("url", "jdbc:oracle:thin:@db.example.com:1521:ORCL");
        sid.put("table_path", "HR.EMP");

        List<LineageDataset> datasets = LineageDatasetFactory.fromConnectorOptions("Oracle", sid);

        assertEquals(1, datasets.size());
        assertEquals("oracle://db.example.com:1521", datasets.get(0).namespace());
        assertEquals("HR.EMP", datasets.get(0).name());

        Map<String, Object> service = new LinkedHashMap<>();
        service.put("url", "jdbc:oracle:thin:@//db.example.com:1521/svc");
        service.put("table_path", "HR.EMP");

        datasets = LineageDatasetFactory.fromConnectorOptions("Oracle", service);

        assertEquals(1, datasets.size());
        assertEquals("oracle://db.example.com:1521", datasets.get(0).namespace());
        assertEquals("HR.EMP", datasets.get(0).name());
    }

    @Test
    void extractsSqlServerUrlWithSemicolonProperties() {
        Map<String, Object> options = new LinkedHashMap<>();
        options.put("base-url", "jdbc:sqlserver://db.example.com:1433;databaseName=app");
        options.put("table-names", Arrays.asList("app.dbo.orders"));

        List<LineageDataset> datasets =
                LineageDatasetFactory.fromConnectorOptions("SqlServer-CDC", options);

        assertEquals(1, datasets.size());
        assertEquals("sqlserver://db.example.com:1433", datasets.get(0).namespace());
        assertEquals("app.dbo.orders", datasets.get(0).name());
    }

    @Test
    void usesWellKnownDefaultPortsWhenTheUrlOmitsThem() {
        Map<String, Object> mysql = new LinkedHashMap<>();
        mysql.put("url", "jdbc:mysql://db.example.com/sales");
        mysql.put("table", "orders");

        List<LineageDataset> datasets = LineageDatasetFactory.fromConnectorOptions("Jdbc", mysql);

        assertEquals(1, datasets.size());
        assertEquals("mysql://db.example.com:3306", datasets.get(0).namespace());
        assertEquals("sales.orders", datasets.get(0).name());

        Map<String, Object> postgres = new LinkedHashMap<>();
        postgres.put("url", "jdbc:postgresql://db.example.com/warehouse");
        postgres.put("table", "orders");

        datasets = LineageDatasetFactory.fromConnectorOptions("Jdbc", postgres);

        assertEquals(1, datasets.size());
        assertEquals("postgresql://db.example.com:5432", datasets.get(0).namespace());
        assertEquals("warehouse.orders", datasets.get(0).name());

        Map<String, Object> sqlServer = new LinkedHashMap<>();
        sqlServer.put("base-url", "jdbc:sqlserver://db.example.com;databaseName=app");
        sqlServer.put("table-names", Arrays.asList("app.dbo.orders"));

        datasets = LineageDatasetFactory.fromConnectorOptions("SqlServer-CDC", sqlServer);

        assertEquals(1, datasets.size());
        assertEquals("sqlserver://db.example.com:1433", datasets.get(0).namespace());
        assertEquals("app.dbo.orders", datasets.get(0).name());

        Map<String, Object> oracle = new LinkedHashMap<>();
        oracle.put("url", "jdbc:oracle:thin:@//db.example.com/svc");
        oracle.put("table_path", "HR.EMP");

        datasets = LineageDatasetFactory.fromConnectorOptions("Oracle", oracle);

        assertEquals(1, datasets.size());
        assertEquals("oracle://db.example.com:1521", datasets.get(0).namespace());
        assertEquals("HR.EMP", datasets.get(0).name());
    }

    private static Map<String, Object> paimonOptions() {
        Map<String, Object> options = new LinkedHashMap<>();
        options.put("warehouse", "s3a://lineage-paimon-warehouse/");
        options.put("catalog_name", "paimon_s3");
        options.put("database", "seatunnel_lineage_verify");
        options.put("table", "st_verify_paimon");
        Map<String, Object> hadoopConf = new LinkedHashMap<>();
        hadoopConf.put("fs.s3a.endpoint", "http://example.invalid");
        options.put("paimon.hadoop.conf", hadoopConf);
        return options;
    }

    private static final class CapturingAppender extends AbstractAppender {
        private final List<LogEvent> events = new ArrayList<>();

        private CapturingAppender() {
            super("LineageDatasetFactoryTest", null, PatternLayout.createDefaultLayout());
        }

        @Override
        public void append(LogEvent event) {
            events.add(event.toImmutable());
        }
    }
}
