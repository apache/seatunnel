/*
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements.  See the NOTICE file distributed with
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

package org.apache.seatunnel.common.utils;

import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

import java.util.Map;

public class SqlFunctionSecretMaskerTest {

    @Test
    public void testNullAndEmptyAreReturnedAsIs() {
        Assertions.assertNull(SqlFunctionSecretMasker.mask(null));
        Assertions.assertEquals("", SqlFunctionSecretMasker.mask(""));
    }

    @Test
    public void testTextWithoutRegisteredCallIsUnchanged() {
        String sql = "SELECT id, UPPER(name) FROM t WHERE note = 'ordinary'";
        Assertions.assertSame(sql, SqlFunctionSecretMasker.mask(sql));
    }

    @Test
    public void testMasksKeyLiteral() {
        Assertions.assertEquals(
                "SM4_ENCRYPT(name, '******')",
                SqlFunctionSecretMasker.mask("SM4_ENCRYPT(name, 'mySecretPass')"));
    }

    @Test
    public void testMasksKeyAndIvLiterals() {
        Assertions.assertEquals(
                "SM4_DECRYPT(secret, '******', '******')",
                SqlFunctionSecretMasker.mask(
                        "SM4_DECRYPT(secret, 'mySecretPass', '1234567890123456')"));
    }

    @Test
    public void testKeepsValueArgumentAndMasksNestedCall() {
        Assertions.assertEquals(
                "SM4_DECRYPT(SM4_ENCRYPT(name, '******'), '******')",
                SqlFunctionSecretMasker.mask(
                        "SM4_DECRYPT(SM4_ENCRYPT(name, 'mySecretPass'), 'wrongKeyPass')"));
    }

    @Test
    public void testFunctionNameIsCaseInsensitive() {
        Assertions.assertEquals(
                "sm4_encrypt(name, '******')",
                SqlFunctionSecretMasker.mask("sm4_encrypt(name, 'mySecretPass')"));
        Assertions.assertEquals(
                "Sm4_Decrypt(secret, '******')",
                SqlFunctionSecretMasker.mask("Sm4_Decrypt(secret, 'mySecretPass')"));
    }

    @Test
    public void testMasksInsideFullStatement() {
        Assertions.assertEquals(
                "SELECT id, SM4_DECRYPT(secret, '******', '******') AS s FROM t WHERE id > 1",
                SqlFunctionSecretMasker.mask(
                        "SELECT id, SM4_DECRYPT(secret, 'mySecretPass', '1234567890123456')"
                                + " AS s FROM t WHERE id > 1"));
    }

    @Test
    public void testMasksBase64KeyForm() {
        Assertions.assertEquals(
                "SM4_DECRYPT(secret, '******', '******')",
                SqlFunctionSecretMasker.mask(
                        "SM4_DECRYPT(secret, 'ASNFZ4mrze/uNf0Sb1sXSw==', 'ASNFZ4mrze/uNf0S')"));
    }

    @Test
    public void testColumnReferenceKeyIsUnchanged() {
        // A key taken from a column holds no literal, so the call text stays readable.
        Assertions.assertEquals(
                "SM4_ENCRYPT(name, key_col)",
                SqlFunctionSecretMasker.mask("SM4_ENCRYPT(name, key_col)"));
    }

    @Test
    public void testMasksLiteralsInsideKeyExpression() {
        Assertions.assertEquals(
                "SM4_ENCRYPT(name, CONCAT('******', '******'))",
                SqlFunctionSecretMasker.mask("SM4_ENCRYPT(name, CONCAT('my', 'SecretPass'))"));
    }

    @Test
    public void testIgnoresLookalikeIdentifiers() {
        // The name must be a standalone identifier followed by an argument list.
        Assertions.assertSame(
                "XSM4_ENCRYPT(name, 'mySecretPass')",
                SqlFunctionSecretMasker.mask("XSM4_ENCRYPT(name, 'mySecretPass')"));
        Assertions.assertSame(
                "SM4_ENCRYPTX(name, 'mySecretPass')",
                SqlFunctionSecretMasker.mask("SM4_ENCRYPTX(name, 'mySecretPass')"));
    }

    @Test
    public void testAllowsWhitespaceBeforeArgumentList() {
        Assertions.assertEquals(
                "SM4_ENCRYPT (name, '******')",
                SqlFunctionSecretMasker.mask("SM4_ENCRYPT (name, 'mySecretPass')"));
    }

    @Test
    public void testMasksEscapedQuoteKeyLiteral() {
        Assertions.assertEquals(
                "SM4_ENCRYPT(name, '******')",
                SqlFunctionSecretMasker.mask("SM4_ENCRYPT(name, 'my''SecretPass')"));
    }

    @Test
    public void testMasksMultipleCallsInOneText() {
        Assertions.assertEquals(
                "SM4_ENCRYPT(a, '******') AND SM4_DECRYPT(b, '******', '******')",
                SqlFunctionSecretMasker.mask(
                        "SM4_ENCRYPT(a, 'mySecretPass') AND"
                                + " SM4_DECRYPT(b, 'mySecretPass', '1234567890123456')"));
    }

    @Test
    public void testUnbalancedCallMasksRemainderConservatively() {
        // Truncated text must never emit the secret unmasked.
        String masked = SqlFunctionSecretMasker.mask("SM4_ENCRYPT(name, 'mySecretPass'");
        Assertions.assertFalse(masked.contains("mySecretPass"), "Actual: " + masked);
        Assertions.assertTrue(masked.contains("******"), "Actual: " + masked);
    }

    @Test
    public void testNestedFunctionLiteralsOutsideSecretPositionsAreKept() {
        // Literals of ordinary functions are preserved; only the secret positions are masked.
        Assertions.assertEquals(
                "CONCAT(SM4_ENCRYPT(name, '******'), '-suffix')",
                SqlFunctionSecretMasker.mask(
                        "CONCAT(SM4_ENCRYPT(name, 'mySecretPass'), '-suffix')"));
    }

    @Test
    public void testMasksCustomRegisteredFunction() {
        // The scanner is function agnostic: any function and secret positions can be registered.
        Map<String, int[]> custom = Map.of("SECRET_LOOKUP", new int[] {0});
        Assertions.assertEquals(
                "SECRET_LOOKUP('******', filter)",
                SqlFunctionSecretMasker.mask("SECRET_LOOKUP('pw123', filter)", custom));
    }

    @Test
    public void testUnregisteredFunctionIsUnchanged() {
        // Only the registered functions are masked; other functions keep their literals until
        // they are registered.
        String sql = "AES_ENCRYPT(name, 'aesKey123')";
        Assertions.assertSame(sql, SqlFunctionSecretMasker.mask(sql));
    }
}
