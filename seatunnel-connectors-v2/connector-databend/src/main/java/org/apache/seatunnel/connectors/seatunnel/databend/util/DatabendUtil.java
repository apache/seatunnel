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

package org.apache.seatunnel.connectors.seatunnel.databend.util;

import org.apache.seatunnel.api.configuration.ReadonlyConfig;
import org.apache.seatunnel.api.table.catalog.CatalogTable;
import org.apache.seatunnel.api.table.type.BasicType;
import org.apache.seatunnel.api.table.type.DecimalType;
import org.apache.seatunnel.api.table.type.LocalTimeType;
import org.apache.seatunnel.api.table.type.PrimitiveByteArrayType;
import org.apache.seatunnel.api.table.type.SeaTunnelDataType;
import org.apache.seatunnel.api.table.type.SeaTunnelRow;
import org.apache.seatunnel.api.table.type.SeaTunnelRowType;
import org.apache.seatunnel.connectors.seatunnel.databend.config.DatabendOptions;
import org.apache.seatunnel.connectors.seatunnel.databend.config.DatabendSinkConfig;
import org.apache.seatunnel.connectors.seatunnel.databend.config.DatabendSourceConfig;
import org.apache.seatunnel.connectors.seatunnel.databend.exception.DatabendConnectorErrorCode;
import org.apache.seatunnel.connectors.seatunnel.databend.exception.DatabendConnectorException;

import com.databend.jdbc.DatabendConnection;
import lombok.extern.slf4j.Slf4j;

import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Map;
import java.util.Properties;
import java.util.stream.Collectors;

@Slf4j
public class DatabendUtil {

    public static final String DRIVER_NAME = "com.databend.jdbc.DatabendDriver";

    static {
        try {
            Class.forName(DRIVER_NAME);
        } catch (ClassNotFoundException e) {
            throw new DatabendConnectorException(
                    DatabendConnectorErrorCode.CONNECT_FAILED,
                    "Failed to load Databend JDBC driver: " + e.getMessage(),
                    e);
        }
    }

    /** Create a JDBC connection using the provided config */
    public static Connection createConnection(DatabendSourceConfig config) throws SQLException {
        try {
            return DriverManager.getConnection(config.getUrl(), config.getProperties());
        } catch (SQLException e) {
            throw new DatabendConnectorException(
                    DatabendConnectorErrorCode.CONNECT_FAILED,
                    "Failed to create connection to Databend: " + e.getMessage(),
                    e);
        }
    }

    /** Create a JDBC connection using the provided config */
    public static Connection createConnection(DatabendSinkConfig config) throws SQLException {
        try {
            return DriverManager.getConnection(config.getUrl(), config.getProperties());
        } catch (SQLException e) {
            throw new DatabendConnectorException(
                    DatabendConnectorErrorCode.CONNECT_FAILED,
                    "Failed to create connection to Databend: " + e.getMessage(),
                    e);
        }
    }

    /** Create a JDBC connection using the provided ReadonlyConfig */
    public static Connection createConnection(ReadonlyConfig config) throws SQLException {
        String url = config.get(DatabendOptions.URL);
        Boolean ssl = config.getOptional(DatabendOptions.SSL).orElse(null);
        String username = config.get(DatabendOptions.USERNAME);
        String password = config.get(DatabendOptions.PASSWORD);

        Properties properties = new Properties();
        if (config.getOptional(DatabendOptions.JDBC_CONFIG).isPresent()) {
            Map<String, String> jdbcConfig = config.get(DatabendOptions.JDBC_CONFIG);
            jdbcConfig.forEach(properties::setProperty);
        }

        if (!properties.containsKey("user")) {
            properties.setProperty("user", username);
        }
        if (!properties.containsKey("password")) {
            properties.setProperty("password", password);
        }
        if (ssl != null) {
            properties.setProperty("ssl", ssl.toString());
        }

        try {
            return DriverManager.getConnection(url, properties);
        } catch (SQLException e) {
            throw new DatabendConnectorException(
                    DatabendConnectorErrorCode.CONNECT_FAILED,
                    "Failed to create connection to Databend: " + e.getMessage(),
                    e);
        }
    }

    /** Convert a ResultSet row to SeaTunnelRow */
    public static SeaTunnelRow convertToSeaTunnelRow(ResultSet resultSet, SeaTunnelRowType rowType)
            throws SQLException {
        if (resultSet == null) {
            throw new IllegalArgumentException("ResultSet cannot be null");
        }
        if (rowType == null) {
            throw new IllegalArgumentException("RowType cannot be null");
        }

        int arity = rowType.getFieldNames().length;
        Object[] fields = new Object[arity];
        log.info("Converting ResultSet to SeaTunnelRow with {} fields", arity);

        try {
            for (int i = 0; i < arity; i++) {
                int columnIndex = i + 1;
                String fieldName = rowType.getFieldName(i);
                SeaTunnelDataType<?> fieldType = rowType.getFieldType(i);

                try {
                    Object value = getFieldValue(resultSet, columnIndex, fieldType);
                    fields[i] = value;

                    if (value == null) {
                        log.info("Field {} ({}) [{}]: null", i, fieldName, fieldType.getSqlType());
                    } else {
                        log.info(
                                "Field {} ({}) [{}]: {} ({})",
                                i,
                                fieldName,
                                fieldType.getSqlType(),
                                value,
                                value.getClass().getSimpleName());
                    }
                } catch (SQLException e) {
                    log.error("Error getting field {} ({}): {}", i, fieldName, e.getMessage());
                    fields[i] = null;
                }
            }

            SeaTunnelRow row = new SeaTunnelRow(fields);
            return row;
        } catch (Exception e) {
            log.error("Failed to convert ResultSet to SeaTunnelRow: {}", e.getMessage());
            throw new DatabendConnectorException(
                    DatabendConnectorErrorCode.SQL_OPERATION_FAILED,
                    "Failed to convert ResultSet to SeaTunnelRow: " + e.getMessage(),
                    e);
        }
    }

    private static Object getFieldValue(
            ResultSet resultSet, int columnIndex, SeaTunnelDataType<?> fieldType)
            throws SQLException {
        try {
            if (fieldType instanceof BasicType) {
                BasicType basicType = (BasicType) fieldType;
                switch (basicType.getSqlType()) {
                    case STRING:
                        return resultSet.getString(columnIndex);
                    case INT:
                        int intValue = resultSet.getInt(columnIndex);
                        return resultSet.wasNull() ? null : intValue;
                    case BIGINT:
                        long longValue = resultSet.getLong(columnIndex);
                        return resultSet.wasNull() ? null : longValue;
                    case FLOAT:
                        float floatValue = resultSet.getFloat(columnIndex);
                        return resultSet.wasNull() ? null : floatValue;
                    case DOUBLE:
                        double doubleValue = resultSet.getDouble(columnIndex);
                        return resultSet.wasNull() ? null : doubleValue;
                    case BOOLEAN:
                        boolean boolValue = resultSet.getBoolean(columnIndex);
                        return resultSet.wasNull() ? null : boolValue;
                    case BYTES:
                        return resultSet.getBytes(columnIndex);
                    default:
                        return resultSet.getObject(columnIndex);
                }
            } else if (fieldType instanceof LocalTimeType) {
                LocalTimeType localTimeType = (LocalTimeType) fieldType;
                switch (localTimeType.getSqlType()) {
                    case DATE:
                        java.sql.Date date = resultSet.getDate(columnIndex);
                        return date == null ? null : date.toLocalDate();
                    case TIME:
                        java.sql.Time time = resultSet.getTime(columnIndex);
                        return time == null ? null : time.toLocalTime();
                    case TIMESTAMP:
                        java.sql.Timestamp timestamp = resultSet.getTimestamp(columnIndex);
                        return timestamp == null ? null : timestamp.toLocalDateTime();
                    default:
                        return resultSet.getObject(columnIndex);
                }
            } else if (fieldType instanceof DecimalType) {
                return resultSet.getBigDecimal(columnIndex);
            } else if (fieldType instanceof PrimitiveByteArrayType) {
                return readBinary(resultSet, columnIndex);
            } else {
                return resultSet.getObject(columnIndex);
            }
        } catch (SQLException e) {
            log.error(
                    "Error getting field value at index {}, type {}: {}",
                    columnIndex,
                    fieldType.getClass().getSimpleName(),
                    e.getMessage());
            throw e;
        }
    }

    /**
     * Reads a BINARY or VARBINARY column. databend-jdbc 0.3.7 has no binary value handler: it
     * returns the value as the hex text the server sends, such as "00FF10", and its getBytes throws
     * for any non-null value. Decode that text into the bytes it encodes. The server sends hex only
     * under binary_output_format = hex, which {@link #checkBinaryOutputFormat} verifies first.
     */
    static byte[] readBinary(ResultSet resultSet, int columnIndex) throws SQLException {
        Object value = resultSet.getObject(columnIndex);
        if (value == null) {
            return null;
        }
        if (value instanceof byte[]) {
            return (byte[]) value;
        }
        String text = value.toString();
        try {
            return fromHex(text);
        } catch (IllegalArgumentException e) {
            throw new DatabendConnectorException(
                    DatabendConnectorErrorCode.PARSE_RESPONSE_FAILED,
                    String.format(
                            "Cannot read the binary value of column %d: the driver returned %d"
                                    + " characters that are not hex text (%s)",
                            columnIndex, text.length(), e.getMessage()),
                    e);
        }
    }

    static final String BINARY_OUTPUT_FORMAT_SQL =
            "SELECT value FROM system.settings WHERE name = 'binary_output_format'";

    /**
     * Fails fast when a BYTES column would be read under a binary_output_format other than hex.
     * {@link #readBinary} decodes hex text. Under base64 or utf-8 the server sends other text, and
     * some of it is also valid hex: three zero bytes are "AAAA" in base64, which would decode to
     * the two bytes AA AA. A server older than the setting returns no row and is not checked.
     * Called once when the source reader opens; it does nothing when no field is BYTES.
     */
    public static void checkBinaryOutputFormat(Connection connection, SeaTunnelRowType rowType)
            throws SQLException {
        if (!hasBytesField(rowType)) {
            return;
        }
        try (Statement statement = connection.createStatement();
                ResultSet resultSet = statement.executeQuery(BINARY_OUTPUT_FORMAT_SQL)) {
            if (!resultSet.next()) {
                return;
            }
            String format = resultSet.getString(1);
            if (!"hex".equalsIgnoreCase(format)) {
                throw new DatabendConnectorException(
                        DatabendConnectorErrorCode.ILLEGAL_STATE,
                        String.format(
                                "The Databend source reads BINARY and VARBINARY columns as hex"
                                        + " text, but the server setting binary_output_format is"
                                        + " '%s'. Add session_settings=binary_output_format=hex to"
                                        + " the url, for example"
                                        + " jdbc:databend://host:8000/db?session_settings=binary_output_format=hex",
                                format));
            }
        }
    }

    /**
     * Fails fast when the sink would write BYTES values under a databend-jdbc binary_format other
     * than hex. The sink sends a BYTES value as hex text (see {@link #toHex}), and the driver adds
     * its binary_format url property to the file format of the batch insert: under
     * binary_format=base64 the text CAFE is stored as the bytes 08 01 44. The server settings
     * binary_input_format and binary_output_format do not change this load. Does nothing when no
     * field is BYTES or the connection is not a databend-jdbc connection.
     */
    public static void checkSinkBinaryFormat(Connection connection, SeaTunnelRowType rowType)
            throws SQLException {
        if (!hasBytesField(rowType) || !connection.isWrapperFor(DatabendConnection.class)) {
            return;
        }
        String format = connection.unwrap(DatabendConnection.class).binaryFormat();
        if (format != null && !format.isEmpty() && !"hex".equalsIgnoreCase(format)) {
            throw new DatabendConnectorException(
                    DatabendConnectorErrorCode.ILLEGAL_STATE,
                    String.format(
                            "The Databend sink writes BYTES values as hex text, but the url sets"
                                    + " binary_format=%s, which would load that text as other"
                                    + " bytes. Remove binary_format from the url or set it to hex",
                            format));
        }
    }

    private static boolean hasBytesField(SeaTunnelRowType rowType) {
        for (SeaTunnelDataType<?> fieldType : rowType.getFieldTypes()) {
            if (fieldType instanceof PrimitiveByteArrayType) {
                return true;
            }
        }
        return false;
    }

    private static final char[] HEX_DIGITS = "0123456789ABCDEF".toCharArray();

    /**
     * Encodes bytes as upper case hex text, the form a Databend BINARY column accepts from a batch
     * insert. databend-jdbc 0.3.7 sends a byte[] parameter as the raw bytes, which the server then
     * parses as hex: most values fail, and bytes that happen to be hex digits are stored as other
     * bytes.
     */
    public static String toHex(byte[] bytes) {
        char[] chars = new char[bytes.length * 2];
        for (int i = 0; i < bytes.length; i++) {
            chars[2 * i] = HEX_DIGITS[(bytes[i] >> 4) & 0x0F];
            chars[2 * i + 1] = HEX_DIGITS[bytes[i] & 0x0F];
        }
        return new String(chars);
    }

    /**
     * Decodes hex text in either case into bytes.
     *
     * @throws IllegalArgumentException if the text has an odd length or a character that is not an
     *     ASCII hex digit
     */
    static byte[] fromHex(String hex) {
        if (hex.length() % 2 != 0) {
            throw new IllegalArgumentException("odd number of hex digits");
        }
        byte[] bytes = new byte[hex.length() / 2];
        for (int i = 0; i < bytes.length; i++) {
            int high = hexValue(hex.charAt(2 * i));
            int low = hexValue(hex.charAt(2 * i + 1));
            if (high < 0 || low < 0) {
                throw new IllegalArgumentException(
                        "non hex character in the pair at offset " + (2 * i));
            }
            bytes[i] = (byte) ((high << 4) | low);
        }
        return bytes;
    }

    private static int hexValue(char c) {
        if (c >= '0' && c <= '9') {
            return c - '0';
        }
        if (c >= 'a' && c <= 'f') {
            return c - 'a' + 10;
        }
        if (c >= 'A' && c <= 'F') {
            return c - 'A' + 10;
        }
        return -1;
    }

    /** Convert a value from Databend type to SeaTunnel type */
    private static Object convertFromDatabendType(
            ResultSet resultSet, int index, SeaTunnelDataType<?> fieldType) throws SQLException {
        switch (fieldType.getSqlType()) {
            case STRING:
                return resultSet.getString(index);
            case BOOLEAN:
                return resultSet.getBoolean(index);
            case TINYINT:
                return resultSet.getByte(index);
            case SMALLINT:
                return resultSet.getShort(index);
            case INT:
                return resultSet.getInt(index);
            case BIGINT:
                return resultSet.getLong(index);
            case FLOAT:
                return resultSet.getFloat(index);
            case DOUBLE:
                return resultSet.getDouble(index);
            case DECIMAL:
                return resultSet.getBigDecimal(index);
            case DATE:
                return resultSet.getDate(index);
            case TIME:
                return resultSet.getTime(index);
            case TIMESTAMP:
                return resultSet.getTimestamp(index);
            case BYTES:
                return resultSet.getBytes(index);
            default:
                return resultSet.getObject(index);
        }
    }

    /** Generate a table exists query */
    public static String generateTableExistsQuery(String database, String table) {
        StringBuilder sql = new StringBuilder("SELECT 1 FROM information_schema.tables WHERE ");
        if (database != null && !database.isEmpty()) {
            sql.append("table_schema = '").append(database).append("' AND ");
        }
        sql.append("table_name = '").append(table).append("' LIMIT 1");
        return sql.toString();
    }

    /** Check if a table exists in Databend */
    public static boolean tableExists(Connection connection, String database, String table)
            throws SQLException {
        String sql = generateTableExistsQuery(database, table);
        try (PreparedStatement statement = connection.prepareStatement(sql);
                ResultSet resultSet = statement.executeQuery()) {
            return resultSet.next();
        }
    }

    /** Generate an INSERT SQL for a table */
    public static String generateInsertSql(
            String database, String table, CatalogTable catalogTable) {
        SeaTunnelRowType rowType = catalogTable.getSeaTunnelRowType();
        String[] fieldNames = rowType.getFieldNames();

        String columns =
                Arrays.stream(fieldNames)
                        .map(name -> "`" + name + "`")
                        .collect(Collectors.joining(", "));

        String placeholders =
                Arrays.stream(fieldNames).map(field -> "?").collect(Collectors.joining(", "));

        StringBuilder sqlBuilder = new StringBuilder();
        sqlBuilder.append("INSERT INTO ");
        if (database != null && !database.isEmpty()) {
            sqlBuilder.append(database).append(".");
        }
        sqlBuilder.append(table);
        sqlBuilder.append(" (").append(columns).append(") ");
        sqlBuilder.append("VALUES (").append(placeholders).append(")");

        return sqlBuilder.toString();
    }

    /** Get table schema from Databend */
    public static List<String> getTableColumns(Connection connection, String database, String table)
            throws SQLException {
        StringBuilder sql =
                new StringBuilder("SELECT column_name FROM information_schema.columns WHERE ");
        if (database != null && !database.isEmpty()) {
            sql.append("table_schema = '").append(database).append("' AND ");
        }
        sql.append("table_name = '").append(table).append("' ORDER BY ordinal_position");

        List<String> columns = new ArrayList<>();
        try (PreparedStatement statement = connection.prepareStatement(sql.toString());
                ResultSet resultSet = statement.executeQuery()) {
            while (resultSet.next()) {
                columns.add(resultSet.getString("column_name"));
            }
        }
        return columns;
    }

    /** Close resources quietly */
    public static void closeQuietly(AutoCloseable... closeables) {
        for (AutoCloseable closeable : closeables) {
            if (closeable != null) {
                try {
                    closeable.close();
                } catch (Exception e) {
                    log.warn("Error while closing resource: {}", e.getMessage());
                }
            }
        }
    }
}
