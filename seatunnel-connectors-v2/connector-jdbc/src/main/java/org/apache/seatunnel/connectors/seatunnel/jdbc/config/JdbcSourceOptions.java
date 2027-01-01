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

package org.apache.seatunnel.connectors.seatunnel.jdbc.config;

import org.apache.seatunnel.api.configuration.Option;
import org.apache.seatunnel.api.configuration.Options;
import org.apache.seatunnel.connectors.seatunnel.jdbc.source.StringSplitMode;
import org.apache.seatunnel.connectors.seatunnel.jdbc.source.StringSplitStrategy;

import java.util.List;

@SuppressWarnings("checkstyle:MagicNumber")
public class JdbcSourceOptions extends JdbcCommonOptions {

    public static final Option<String> TABLE_PATH =
            Options.key("table_path")
                    .stringType()
                    .noDefaultValue()
                    .withDescription("table full path");

    public static final Option<String> WHERE_CONDITION =
            Options.key("where_condition")
                    .stringType()
                    .noDefaultValue()
                    .withDescription(
                            "Common row filter conditions for all tables/queries, must start with `where`. for example `where id > 100`");

    public static final Option<List<JdbcSourceTableConfig>> TABLE_LIST =
            Options.key("table_list")
                    .listType(JdbcSourceTableConfig.class)
                    .noDefaultValue()
                    .withDescription("table list config");

    public static final Option<Integer> SPLIT_SIZE =
            Options.key("split.size")
                    .intType()
                    .defaultValue(8096)
                    .withDescription(
                            "The split size (number of rows) of table snapshot, captured tables are split into multiple splits when read     of table.");

    public static final Option<Double> SPLIT_EVEN_DISTRIBUTION_FACTOR_UPPER_BOUND =
            Options.key("split.even-distribution.factor.upper-bound")
                    .doubleType()
                    .defaultValue(100.0d)
                    .withDescription(
                            "The upper bound of split key distribution factor. The distribution factor is used to determine whether the"
                                    + " table is evenly distribution or not."
                                    + " The table chunks would use evenly calculation optimization when the data distribution is even,"
                                    + " and the query for splitting would happen when it is uneven."
                                    + " The distribution factor could be calculated by (MAX(id) - MIN(id) + 1) / rowCount.");

    public static final Option<Double> SPLIT_EVEN_DISTRIBUTION_FACTOR_LOWER_BOUND =
            Options.key("split.even-distribution.factor.lower-bound")
                    .doubleType()
                    .defaultValue(0.05d)
                    .withDescription(
                            "The lower bound of split key distribution factor. The distribution factor is used to determine whether the"
                                    + " table is evenly distribution or not."
                                    + " The table chunks would use evenly calculation optimization when the data distribution is even,"
                                    + " and the query for splitting would happen when it is uneven."
                                    + " The distribution factor could be calculated by (MAX(id) - MIN(id) + 1) / rowCount.");

    public static final Option<Integer> SPLIT_SAMPLE_SHARDING_THRESHOLD =
            Options.key("split.sample-sharding.threshold")
                    .intType()
                    .defaultValue(1000) // 1000 shards
                    .withDescription(
                            "The threshold of estimated shard count to trigger the sample sharding strategy. "
                                    + "When the distribution factor is outside the upper and lower bounds, "
                                    + "and if the estimated shard count (approximateRowCnt/chunkSize) exceeds this threshold, "
                                    + "the sample sharding strategy will be used. "
                                    + "This strategy can help to handle large datasets more efficiently. "
                                    + "The default value is 1000 shards.");

    public static final Option<Integer> SPLIT_INVERSE_SAMPLING_RATE =
            Options.key("split.inverse-sampling.rate")
                    .intType()
                    .defaultValue(1000) // 1/1000 sampling rate
                    .withDescription(
                            "The inverse of the sampling rate for the sample sharding strategy. "
                                    + "The value represents the denominator of the sampling rate fraction. "
                                    + "For example, a value of 1000 means a sampling rate of 1/1000. "
                                    + "This parameter is used when the sample sharding strategy is triggered.");

    public static final Option<Boolean> SPLIT_HASH_SHARD_PARALLELISM_CAP =
            Options.key("split.hash-shard-parallelism-cap")
                    .booleanType()
                    .defaultValue(true)
                    .withDescription(
                            "Cap the hash chunk count for String split columns at the reader "
                                    + "parallelism explicitly configured on the source plugin. "
                                    + "Hash chunk predicates wrap the split column in a hash "
                                    + "function (for example ABS(MD5(col) % N)) that no index can "
                                    + "serve, so every chunk scans the whole table and the total "
                                    + "scan cost grows linearly with the chunk count. Capping at "
                                    + "the parallelism keeps every reader busy while bounding the "
                                    + "read amplification.");

    public static final Option<Boolean> SPLIT_ALLOW_SAMPLING =
            Options.key("split.allow-sampling")
                    .booleanType()
                    .defaultValue(true)
                    .withDescription(
                            "Whether to allow sampling-based sharding strategy. "
                                    + "When set to false, the system will fall back to unevenly-sized chunk splitting (iterative query approach) regardless of the shard count. "
                                    + "The default value is true.");

    public static final Option<Boolean> USE_SELECT_COUNT =
            Options.key("use_select_count")
                    .booleanType()
                    .defaultValue(false)
                    .withDescription("Use select count for table count");

    public static final Option<Boolean> SKIP_ANALYZE =
            Options.key("skip_analyze")
                    .booleanType()
                    .defaultValue(false)
                    .withDescription("Skip the analysis of table count");

    public static final Option<Boolean> USE_REGEX =
            Options.key("use_regex")
                    .booleanType()
                    .defaultValue(false)
                    .withDescription("Use regular expression for table path matching");

    public static final Option<QueryTableMetadataMergeMode> QUERY_TABLE_METADATA_MERGE =
            Options.key("query_table_metadata_merge")
                    .enumType(QueryTableMetadataMergeMode.class)
                    .defaultValue(QueryTableMetadataMergeMode.NONE)
                    .withDescription(
                            "How much metadata of the underlying physical table is merged into the schema"
                                    + " derived from a query-only source table. Only applies when table_path is not"
                                    + " configured and the query is verified to map to a single physical table, which"
                                    + " requires every result label to match its reported physical column name."
                                    + " The driver must also report the origin table of every result column (works"
                                    + " for MySQL-family drivers; PostgreSQL, Oracle, SQL Server, DuckDB and SAP HANA"
                                    + " do not report a usable origin, so use table_path there). NONE (default) keeps"
                                    + " the query-derived schema and preserves the behavior before this option existed;"
                                    + " COMMENT merges the column comments and table comment; ALL additionally merges"
                                    + " the table options, primary key, constraint keys and partition keys — the same"
                                    + " result as configuring table_path together with query. ALL assumes the query"
                                    + " preserves the underlying table's row cardinality: a one-sided join such as"
                                    + " `SELECT t.* FROM t JOIN t2 ...` is not detected as multi-table and can produce"
                                    + " duplicated rows that a generated-upsert sink collapses, so verify the join"
                                    + " shape before enabling it.");

    public static final Option<Integer> FETCH_SIZE =
            Options.key("fetch_size")
                    .intType()
                    .defaultValue(0)
                    .withDescription(
                            "For queries that return a large number of objects, "
                                    + "you can configure the row fetch size used in the query to improve performance by reducing the number database hits required to satisfy the selection criteria. Zero means use jdbc default value.");

    public static final Option<String> PARTITION_COLUMN =
            Options.key("partition_column")
                    .stringType()
                    .noDefaultValue()
                    .withDescription("partition column");

    public static final Option<String> PARTITION_UPPER_BOUND =
            Options.key("partition_upper_bound")
                    .stringType()
                    .noDefaultValue()
                    .withDescription("partition upper bound");

    public static final Option<String> PARTITION_LOWER_BOUND =
            Options.key("partition_lower_bound")
                    .stringType()
                    .noDefaultValue()
                    .withDescription("partition lower bound");

    public static final Option<Integer> PARTITION_NUM =
            Options.key("partition_num")
                    .intType()
                    .noDefaultValue()
                    .withDescription("partition num");

    public static final Option<StringSplitMode> STRING_SPLIT_MODE =
            Options.key("split.string_split_mode")
                    .enumType(StringSplitMode.class)
                    .defaultValue(StringSplitMode.SAMPLE)
                    .withDescription(
                            "Supports different string splitting algorithms. By default, `sample` is used to determine the split by sampling the string value. You can switch to `charset_based` to enable charset-based string splitting algorithm. When set to `charset_based`, the algorithm assumes characters of partition_column are within ASCII range 32-126, which covers most character-based splitting scenarios.");

    public static final Option<StringSplitStrategy> STRING_SPLIT_STRATEGY =
            Options.key("split.string-strategy")
                    .enumType(StringSplitStrategy.class)
                    .noDefaultValue()
                    .withDescription(
                            "Controls how String partition columns are split. `range` uses range-based splitting, `hash` uses hash-based splitting, `none` disables String splitting, and `auto` prefers range splitting then falls back to hash when needed. `range` and `auto` currently require MySQL binary collation and fixed-length printable ASCII key values. When this option is not set, SeaTunnel keeps the existing split.string_split_mode behavior.");

    public static final Option<String> STRING_SPLIT_MODE_COLLATE =
            Options.key("split.string_split_mode_collate")
                    .stringType()
                    .noDefaultValue()
                    .withDescription(
                            "Specifies the collation to use when string_split_mode is set to `charset_based` and the table has a special collation. If not specified, the database's default collation will be used.");

    public static final Option<Boolean> ENABLE_CONCURRENT_READ =
            Options.key("enable_concurrent_read")
                    .booleanType()
                    .defaultValue(true)
                    .withDescription(
                            "Whether to enable concurrent read with split during snapshot phase. "
                                    + "When set to false, the source reads the table as a single split "
                                    + "without any split analysis, which is useful for tables without indexes.");

    public static final Option<Boolean> NUMERIC_SPECIAL_VALUE_AS_NULL =
            Options.key("numeric_special_value_as_null")
                    .booleanType()
                    .defaultValue(false)
                    .withDescription(
                            "numeric special value as null, if true, the numeric special values (NaN, Infinity, -Infinity) which cannot be represented as BigDecimal will be read as null. Only support for PostgreSQL at now.");
}
