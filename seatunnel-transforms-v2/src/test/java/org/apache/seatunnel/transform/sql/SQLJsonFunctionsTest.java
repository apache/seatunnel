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

package org.apache.seatunnel.transform.sql;

import org.apache.seatunnel.api.configuration.ReadonlyConfig;
import org.apache.seatunnel.api.table.catalog.CatalogTable;
import org.apache.seatunnel.api.table.catalog.CatalogTableUtil;
import org.apache.seatunnel.api.table.type.BasicType;
import org.apache.seatunnel.api.table.type.SeaTunnelDataType;
import org.apache.seatunnel.api.table.type.SeaTunnelRow;
import org.apache.seatunnel.api.table.type.SeaTunnelRowType;
import org.apache.seatunnel.common.exception.SeaTunnelRuntimeException;
import org.apache.seatunnel.transform.sql.zeta.functions.JsonFunction;

import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

import java.util.Collections;
import java.util.List;

public class SQLJsonFunctionsTest {

    private SeaTunnelRow runSql(String query, SeaTunnelRowType rowType, Object... values) {
        CatalogTable table = CatalogTableUtil.getCatalogTable("test", rowType);
        ReadonlyConfig config = ReadonlyConfig.fromMap(Collections.singletonMap("query", query));
        SQLTransform transform = new SQLTransform(config, table);
        List<SeaTunnelRow> out = transform.transformRow(new SeaTunnelRow(values));
        Assertions.assertNotNull(out);
        Assertions.assertFalse(out.isEmpty());
        return out.get(0);
    }

    private SeaTunnelRowType stringRowType(String field) {
        return new SeaTunnelRowType(
                new String[] {field}, new SeaTunnelDataType[] {BasicType.STRING_TYPE});
    }

    @Test
    public void testExtractsStringValue() {
        SeaTunnelRow out =
                runSql(
                        "select GET_JSON_OBJECT(name, '$.a') as r from dual",
                        stringRowType("name"),
                        "{\"a\":\"hello\"}");
        Assertions.assertEquals("hello", out.getField(0));
    }

    @Test
    public void testExtractsNumberValue() {
        SeaTunnelRow out =
                runSql(
                        "select GET_JSON_OBJECT(name, '$.a') as r from dual",
                        stringRowType("name"),
                        "{\"a\":42}");
        Assertions.assertEquals("42", out.getField(0));
    }

    @Test
    public void testExtractsDecimalNumber() {
        SeaTunnelRow out =
                runSql(
                        "select GET_JSON_OBJECT(name, '$.a') as r from dual",
                        stringRowType("name"),
                        "{\"a\":1.5}");
        Assertions.assertEquals("1.5", out.getField(0));
    }

    @Test
    public void testExtractsDecimalBeyondDoublePrecision() {
        // A double keeps about 17 significant digits; the extracted text must keep them all.
        SeaTunnelRowType rowType = stringRowType("name");
        Assertions.assertEquals(
                "12345678901234567.89",
                runSql(
                                "select GET_JSON_OBJECT(name, '$.amount') as r from dual",
                                rowType,
                                "{\"amount\":12345678901234567.89}")
                        .getField(0));
        Assertions.assertEquals(
                "0.1234567890123456789",
                runSql(
                                "select GET_JSON_OBJECT(name, '$.rate') as r from dual",
                                rowType,
                                "{\"rate\":0.1234567890123456789}")
                        .getField(0));
        Assertions.assertEquals(
                "{\"amount\":12345678901234567.89}",
                runSql(
                                "select GET_JSON_OBJECT(name, '$.order') as r from dual",
                                rowType,
                                "{\"order\":{\"amount\":12345678901234567.89}}")
                        .getField(0));
    }

    @Test
    public void testExtractsDecimalAsWritten() {
        // No rounding to a double and no switch to scientific notation.
        SeaTunnelRowType rowType = stringRowType("name");
        Assertions.assertEquals(
                "0.00000015",
                runSql(
                                "select GET_JSON_OBJECT(name, '$.a') as r from dual",
                                rowType,
                                "{\"a\":0.00000015}")
                        .getField(0));
        Assertions.assertEquals(
                "19.90",
                runSql(
                                "select GET_JSON_OBJECT(name, '$.a') as r from dual",
                                rowType,
                                "{\"a\":19.90}")
                        .getField(0));
        Assertions.assertEquals(
                "100.0",
                runSql(
                                "select GET_JSON_OBJECT(name, '$.a') as r from dual",
                                rowType,
                                "{\"a\":100.0}")
                        .getField(0));
    }

    @Test
    public void testExtractsDecimalInContainerAsWritten() {
        // Numbers inside a returned object or array use the same plain notation as a scalar.
        SeaTunnelRowType rowType = stringRowType("name");
        Assertions.assertEquals(
                "[0.00000015]",
                runSql(
                                "select GET_JSON_OBJECT(name, '$.a') as r from dual",
                                rowType,
                                "{\"a\":[0.00000015]}")
                        .getField(0));
        Assertions.assertEquals(
                "{\"b\":100000000000000000000}",
                runSql(
                                "select GET_JSON_OBJECT(name, '$.a') as r from dual",
                                rowType,
                                "{\"a\":{\"b\":1e20}}")
                        .getField(0));
        Assertions.assertEquals(
                "100000",
                runSql("select GET_JSON_OBJECT(name, '$.a') as r from dual", rowType, "{\"a\":1e5}")
                        .getField(0));
    }

    @Test
    public void testExtremeExponentStaysBounded() {
        // Plain notation of 1e100000000 has about 100 million digits. Past Jackson's plain-writing
        // scale limit of +/-9999, scalars and containers use the short scientific form instead.
        SeaTunnelRowType rowType = stringRowType("name");
        String query = "select GET_JSON_OBJECT(name, '$.a') as r from dual";
        assertBoundedText(
                "-1E-100000000", runSql(query, rowType, "{\"a\":-1e-100000000}").getField(0));
        assertBoundedText(
                "1E+100000000", runSql(query, rowType, "{\"a\":1e100000000}").getField(0));
        assertBoundedText(
                "[0.00000015,1E+100000000]",
                runSql(query, rowType, "{\"a\":[0.00000015,1e100000000]}").getField(0));
    }

    @Test
    public void testDecimalAtScaleLimitStaysPlain() {
        // A scale of exactly +/-9999 is still written in plain notation; one more is not.
        SeaTunnelRowType rowType = stringRowType("name");
        String query = "select GET_JSON_OBJECT(name, '$.a') as r from dual";
        String smallest = "0." + "0".repeat(9998) + "1";
        String largest = "1" + "0".repeat(9999);
        Assertions.assertEquals(smallest, runSql(query, rowType, "{\"a\":1e-9999}").getField(0));
        Assertions.assertEquals(
                "[" + largest + "]", runSql(query, rowType, "{\"a\":[1e9999]}").getField(0));
        assertBoundedText("1E-10000", runSql(query, rowType, "{\"a\":1e-10000}").getField(0));
        assertBoundedText("[1E+10000]", runSql(query, rowType, "{\"a\":[1e10000]}").getField(0));
    }

    @Test
    public void testDecimalBeyondDoubleRangeKeepsItsValue() {
        // 1e400 does not fit a double; it must not come back as Infinity.
        SeaTunnelRowType rowType = stringRowType("name");
        String query = "select GET_JSON_OBJECT(name, '$.a') as r from dual";
        String value = "1" + "0".repeat(400);
        Assertions.assertEquals(value, runSql(query, rowType, "{\"a\":1e400}").getField(0));
        Assertions.assertEquals(
                "[-" + value + "]", runSql(query, rowType, "{\"a\":[-1e400]}").getField(0));
    }

    private static void assertBoundedText(String expected, Object actual) {
        // Check the length first so that a failure does not print a huge string.
        String text = (String) actual;
        Assertions.assertTrue(text.length() <= 64, () -> "result length " + text.length());
        Assertions.assertEquals(expected, text);
    }

    @Test
    public void testExtractsBooleanValue() {
        SeaTunnelRow out =
                runSql(
                        "select GET_JSON_OBJECT(name, '$.a') as r from dual",
                        stringRowType("name"),
                        "{\"a\":true}");
        Assertions.assertEquals("true", out.getField(0));
    }

    @Test
    public void testExtractsObjectAsRawJson() {
        SeaTunnelRow out =
                runSql(
                        "select GET_JSON_OBJECT(name, '$.a') as r from dual",
                        stringRowType("name"),
                        "{\"a\":{\"b\":1}}");
        Assertions.assertEquals("{\"b\":1}", out.getField(0));
    }

    @Test
    public void testExtractsArrayAsRawJson() {
        SeaTunnelRow out =
                runSql(
                        "select GET_JSON_OBJECT(name, '$.a') as r from dual",
                        stringRowType("name"),
                        "{\"a\":[1,2,3]}");
        Assertions.assertEquals("[1,2,3]", out.getField(0));
    }

    @Test
    public void testExtractsArrayElement() {
        SeaTunnelRow out =
                runSql(
                        "select GET_JSON_OBJECT(name, '$.a[1]') as r from dual",
                        stringRowType("name"),
                        "{\"a\":[10,20,30]}");
        Assertions.assertEquals("20", out.getField(0));
    }

    @Test
    public void testNestedPath() {
        SeaTunnelRow out =
                runSql(
                        "select GET_JSON_OBJECT(name, '$.a.b.c') as r from dual",
                        stringRowType("name"),
                        "{\"a\":{\"b\":{\"c\":\"deep\"}}}");
        Assertions.assertEquals("deep", out.getField(0));
    }

    @Test
    public void testNestedArrayAndObject() {
        SeaTunnelRow out =
                runSql(
                        "select GET_JSON_OBJECT(name, '$.a[0].b') as r from dual",
                        stringRowType("name"),
                        "{\"a\":[{\"b\":\"first\"},{\"b\":\"second\"}]}");
        Assertions.assertEquals("first", out.getField(0));
    }

    @Test
    public void testRootPathReturnsWholeDocument() {
        SeaTunnelRow out =
                runSql(
                        "select GET_JSON_OBJECT(name, '$') as r from dual",
                        stringRowType("name"),
                        "{\"a\":1}");
        Assertions.assertEquals("{\"a\":1}", out.getField(0));
    }

    @Test
    public void testNullJsonReturnsNull() {
        SeaTunnelRow out =
                runSql(
                        "select GET_JSON_OBJECT(name, '$.a') as r from dual",
                        stringRowType("name"),
                        (Object) null);
        Assertions.assertNull(out.getField(0));
    }

    @Test
    public void testInvalidJsonReturnsNull() {
        SeaTunnelRow out =
                runSql(
                        "select GET_JSON_OBJECT(name, '$.a') as r from dual",
                        stringRowType("name"),
                        "not a json");
        Assertions.assertNull(out.getField(0));
    }

    @Test
    public void testMissingPathReturnsNull() {
        SeaTunnelRow out =
                runSql(
                        "select GET_JSON_OBJECT(name, '$.missing') as r from dual",
                        stringRowType("name"),
                        "{\"a\":1}");
        Assertions.assertNull(out.getField(0));
    }

    @Test
    public void testJsonNullValueReturnsNull() {
        SeaTunnelRow out =
                runSql(
                        "select GET_JSON_OBJECT(name, '$.a') as r from dual",
                        stringRowType("name"),
                        "{\"a\":null}");
        Assertions.assertNull(out.getField(0));
    }

    @Test
    public void testArrayIndexOutOfBoundsReturnsNull() {
        SeaTunnelRow out =
                runSql(
                        "select GET_JSON_OBJECT(name, '$.a[5]') as r from dual",
                        stringRowType("name"),
                        "{\"a\":[1,2]}");
        Assertions.assertNull(out.getField(0));
    }

    @Test
    public void testFunctionNameIsCaseInsensitive() {
        // Function names are case-insensitive; the dispatcher upper-cases them.
        SeaTunnelRow out =
                runSql(
                        "select get_json_object(name, '$.a') as r from dual",
                        stringRowType("name"),
                        "{\"a\":\"ok\"}");
        Assertions.assertEquals("ok", out.getField(0));
    }

    @Test
    public void testUsedInCaseWhen() {
        // Reproduces the migration use case from the feature request.
        SeaTunnelRow out =
                runSql(
                        "select case when GET_JSON_OBJECT(name, '$.key1') = 'value1' then 'A'"
                                + " else 'B' end as r from dual",
                        stringRowType("name"),
                        "{\"key1\":\"value1\"}");
        Assertions.assertEquals("A", out.getField(0));
    }

    @Test
    public void testMalformedPathReturnsNull() {
        // Recursive descent, a trailing dot, and a path without the leading '$' are all rejected.
        SeaTunnelRowType rowType = stringRowType("name");
        Assertions.assertNull(
                runSql("select GET_JSON_OBJECT(name, '$..a') as r from dual", rowType, "{\"a\":1}")
                        .getField(0));
        Assertions.assertNull(
                runSql("select GET_JSON_OBJECT(name, '$.a.') as r from dual", rowType, "{\"a\":1}")
                        .getField(0));
        Assertions.assertNull(
                runSql(
                                "select GET_JSON_OBJECT(name, 'a.b') as r from dual",
                                rowType,
                                "{\"a\":{\"b\":1}}")
                        .getField(0));
    }

    @Test
    public void testArgumentCountGuard() {
        Assertions.assertThrows(
                SeaTunnelRuntimeException.class,
                () -> JsonFunction.getJsonObject(Collections.<Object>singletonList("only-one")));
    }
}
