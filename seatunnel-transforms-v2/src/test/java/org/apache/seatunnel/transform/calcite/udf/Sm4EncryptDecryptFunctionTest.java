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

package org.apache.seatunnel.transform.calcite.udf;

import org.apache.seatunnel.api.table.type.BasicType;
import org.apache.seatunnel.api.table.type.PrimitiveByteArrayType;
import org.apache.seatunnel.api.table.type.SeaTunnelDataType;
import org.apache.seatunnel.api.table.type.SeaTunnelRow;
import org.apache.seatunnel.api.table.type.SeaTunnelRowType;
import org.apache.seatunnel.common.exception.SeaTunnelRuntimeException;
import org.apache.seatunnel.transform.calcite.engine.CalciteSQLEngine;
import org.apache.seatunnel.transform.exception.TransformException;

import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

class Sm4EncryptDecryptFunctionTest {

    private static final String KEY = "mySecretPass";
    private static final String IV = "1234567890123456";

    private static SeaTunnelRowType rowType() {
        return new SeaTunnelRowType(
                new String[] {"name"}, new SeaTunnelDataType<?>[] {BasicType.STRING_TYPE});
    }

    private static CalciteSQLEngine engine(String sql) {
        CalciteSQLEngine engine = new CalciteSQLEngine(sql, "test_table", rowType());
        engine.init();
        return engine;
    }

    @Test
    void testFunctionNames() {
        Assertions.assertEquals("SM4_ENCRYPT", new Sm4EncryptFunction().functionName());
        Assertions.assertEquals("SM4_DECRYPT", new Sm4DecryptFunction().functionName());
    }

    @Test
    void testEncryptDecryptEvalRoundTrip() {
        byte[] randomIvCipher = Sm4EncryptFunction.eval("seatunnel-transform", KEY);
        Assertions.assertTrue(randomIvCipher.length > 32);
        Assertions.assertEquals(
                "seatunnel-transform", Sm4DecryptFunction.eval(randomIvCipher, KEY));

        byte[] bareCipher = Sm4EncryptFunction.eval("seatunnel-transform", KEY, IV);
        Assertions.assertEquals(32, bareCipher.length);
        Assertions.assertEquals(
                "seatunnel-transform", Sm4DecryptFunction.eval(bareCipher, KEY, IV));
    }

    @Test
    void testNullValueEvalPropagates() {
        Assertions.assertNull(Sm4EncryptFunction.eval(null, KEY));
        Assertions.assertNull(Sm4EncryptFunction.eval(null, KEY, IV));
        Assertions.assertNull(Sm4DecryptFunction.eval((byte[]) null, KEY));
        Assertions.assertNull(Sm4DecryptFunction.eval((byte[]) null, KEY, IV));
    }

    @Test
    void testNullKeyEvalRejected() {
        Assertions.assertThrows(
                SeaTunnelRuntimeException.class, () -> Sm4EncryptFunction.eval("v", null));
        Assertions.assertThrows(
                SeaTunnelRuntimeException.class, () -> Sm4EncryptFunction.eval("v", null, IV));
        Assertions.assertThrows(
                SeaTunnelRuntimeException.class, () -> Sm4DecryptFunction.eval(new byte[32], null));
    }

    @Test
    void testNullIvEvalRejected() {
        Assertions.assertThrows(
                SeaTunnelRuntimeException.class, () -> Sm4EncryptFunction.eval("v", KEY, null));
        Assertions.assertThrows(
                SeaTunnelRuntimeException.class,
                () -> Sm4DecryptFunction.eval(new byte[32], KEY, null));
    }

    @Test
    void testEngineRoundTripThroughGeneratedCode() {
        // The Calcite engine compiles the UDF call into Java source and runs it; this is the
        // real codegen path, including the byte[] <-> ByteString bridge.
        CalciteSQLEngine encryptEngine =
                engine(
                        "SELECT SM4_ENCRYPT(name, '"
                                + KEY
                                + "', '"
                                + IV
                                + "') AS cipher FROM test_table");
        Object cipher =
                encryptEngine
                        .execute(new SeaTunnelRow(new Object[] {"seatunnel"}))
                        .get(0)
                        .getField(0);
        Assertions.assertTrue(cipher instanceof byte[]);
        Assertions.assertEquals(16, ((byte[]) cipher).length);
        encryptEngine.close();

        CalciteSQLEngine decryptEngine = null;
        SeaTunnelRowType cipherRowType =
                new SeaTunnelRowType(
                        new String[] {"cipher_col"},
                        new SeaTunnelDataType<?>[] {PrimitiveByteArrayType.INSTANCE});
        try {
            decryptEngine =
                    new CalciteSQLEngine(
                            "SELECT SM4_DECRYPT(cipher_col, '"
                                    + KEY
                                    + "', '"
                                    + IV
                                    + "') AS plain FROM test_table",
                            "test_table",
                            cipherRowType);
            decryptEngine.init();
            Object plain =
                    decryptEngine
                            .execute(new SeaTunnelRow(new Object[] {cipher}))
                            .get(0)
                            .getField(0);
            Assertions.assertEquals("seatunnel", plain);
        } finally {
            if (decryptEngine != null) {
                decryptEngine.close();
            }
        }
    }

    @Test
    void testEngineNullValuePropagatesThroughGeneratedCode() {
        CalciteSQLEngine encryptEngine =
                engine("SELECT SM4_ENCRYPT(name, '" + KEY + "') AS cipher FROM test_table");
        Object cipher =
                encryptEngine.execute(new SeaTunnelRow(new Object[] {null})).get(0).getField(0);
        Assertions.assertNull(cipher);
        encryptEngine.close();
    }

    @Test
    void testEngineNullKeyFailsThroughGeneratedCode() {
        // CAST(NULL AS VARCHAR) makes the key argument null at execution time; the null-aware
        // registration must pass it to eval (not short-circuit to NULL), where it is rejected.
        CalciteSQLEngine encryptEngine =
                engine("SELECT SM4_ENCRYPT(name, CAST(NULL AS VARCHAR)) AS cipher FROM test_table");
        Assertions.assertThrows(
                TransformException.class,
                () -> encryptEngine.execute(new SeaTunnelRow(new Object[] {"seatunnel"})));
        encryptEngine.close();
    }

    @Test
    void testEngineNullIvFailsThroughGeneratedCode() {
        CalciteSQLEngine encryptEngine =
                engine(
                        "SELECT SM4_ENCRYPT(name, '"
                                + KEY
                                + "', CAST(NULL AS VARCHAR)) AS cipher FROM test_table");
        Assertions.assertThrows(
                TransformException.class,
                () -> encryptEngine.execute(new SeaTunnelRow(new Object[] {"seatunnel"})));
        encryptEngine.close();
    }

    @Test
    void testEngineNullCiphertextDecryptPropagates() {
        SeaTunnelRowType cipherRowType =
                new SeaTunnelRowType(
                        new String[] {"cipher_col"},
                        new SeaTunnelDataType<?>[] {PrimitiveByteArrayType.INSTANCE});
        CalciteSQLEngine decryptEngine =
                new CalciteSQLEngine(
                        "SELECT SM4_DECRYPT(cipher_col, '" + KEY + "') AS plain FROM test_table",
                        "test_table",
                        cipherRowType);
        decryptEngine.init();
        Object plain =
                decryptEngine.execute(new SeaTunnelRow(new Object[] {null})).get(0).getField(0);
        Assertions.assertNull(plain);
        decryptEngine.close();
    }
}
